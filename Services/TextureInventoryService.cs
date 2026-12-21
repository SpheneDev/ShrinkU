using Microsoft.Extensions.Logging;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using ShrinkU.Helpers;

namespace ShrinkU.Services;

/// <summary>
/// Scans Penumbra mod texture files (.tex/.dds) and parses their binary headers to build
/// a format-aware inventory: dimensions, mip count, compression class and VRAM footprint
/// estimates per file, aggregated per mod and in total. Read-only - never modifies files.
/// </summary>
public sealed class TextureInventoryService : IDisposable
{
    private readonly ILogger _logger;
    private readonly PenumbraIpc _penumbraIpc;

    private readonly object _scanLock = new();
    private readonly CancellationTokenSource _disposeCts = new();
    private Task<InventorySnapshot>? _scanInFlight;
    private InventorySnapshot? _snapshot;
    private bool _disposed;

    // Per-file parse cache keyed by path; invalidated when size or write time changes.
    private readonly ConcurrentDictionary<string, CachedFileEntry> _fileCache = new(StringComparer.OrdinalIgnoreCase);

    public TextureInventoryService(ILogger logger, PenumbraIpc penumbraIpc)
    {
        _logger = logger;
        _penumbraIpc = penumbraIpc;
    }

    public event Action? OnInventoryUpdated;

    public bool IsScanning
    {
        get
        {
            lock (_scanLock)
                return _scanInFlight is { IsCompleted: false };
        }
    }

    public double ScanProgress { get; private set; }

    public InventorySnapshot? Snapshot => _snapshot;

    /// <summary>
    /// Returns the cached snapshot or starts a scan. Concurrent callers share one scan.
    /// </summary>
    public Task<InventorySnapshot> GetOrScanAsync(bool forceRescan = false, CancellationToken token = default)
    {
        lock (_scanLock)
        {
            if (!forceRescan && _snapshot != null)
                return Task.FromResult(_snapshot);
            if (_scanInFlight is { IsCompleted: false })
                return _scanInFlight;
            if (_disposed)
                return Task.FromResult(_snapshot ?? new InventorySnapshot { CreatedUtc = DateTime.UtcNow });

            _scanInFlight = Task.Run(() => ScanInternal(_disposeCts.Token), CancellationToken.None);
            return _scanInFlight;
        }
    }

    public void Invalidate()
    {
        _snapshot = null;
    }

    private async Task<InventorySnapshot> ScanInternal(CancellationToken token)
    {
        var sw = System.Diagnostics.Stopwatch.StartNew();
        var snapshot = new InventorySnapshot { CreatedUtc = DateTime.UtcNow };
        try
        {
            ScanProgress = 0;
            var grouped = await _penumbraIpc.ScanModTexturesGroupedAsync().ConfigureAwait(false);
            var allFiles = new List<(string ModKey, string Path)>();
            foreach (var kv in grouped)
            {
                foreach (var file in kv.Value)
                    allFiles.Add((kv.Key, file));
            }

            var total = Math.Max(1, allFiles.Count);
            var results = new TextureFileInfo?[allFiles.Count];
            int processed = 0;

            var parallelOptions = new ParallelOptions
            {
                MaxDegreeOfParallelism = Math.Max(2, Math.Min(Environment.ProcessorCount, 6)),
                CancellationToken = token,
            };

            try
            {
                Parallel.For(0, allFiles.Count, parallelOptions, i =>
                {
                    try
                    {
                        var (modKey, path) = allFiles[i];
                        results[i] = ParseFileCached(modKey, path, token);
                    }
                    catch (OperationCanceledException) { throw; }
                    catch (Exception ex)
                    {
                        try { _logger.LogTrace(ex, "Inventory parse failed for file index {idx}", i); } catch { }
                    }
                    finally
                    {
                        var done = Interlocked.Increment(ref processed);
                        if ((done & 0x3F) == 0)
                            ScanProgress = Math.Min(0.99, done / (double)total);
                    }
                });
            }
            catch (OperationCanceledException)
            {
                try { _logger.LogDebug("Inventory scan cancelled after {ms} ms", sw.ElapsedMilliseconds); } catch { }
                return _snapshot ?? snapshot;
            }

            // Aggregate per mod
            var byMod = new Dictionary<string, ModInventory>(StringComparer.OrdinalIgnoreCase);
            long totalVram = 0, totalProjected = 0, totalSavings = 0;
            int uncompressed = 0, legacy = 0, optimal = 0, unknown = 0, parseFailures = 0;

            for (int i = 0; i < results.Length; i++)
            {
                var info = results[i];
                if (info == null)
                    continue;

                if (!byMod.TryGetValue(info.ModKey, out var mod))
                {
                    mod = new ModInventory { ModKey = info.ModKey };
                    byMod[info.ModKey] = mod;
                }

                mod.FileCount++;
                mod.VramBytes += info.VramBytes;
                mod.ProjectedVramBytes += info.ProjectedVramBytes;
                mod.FileSizeBytes += info.FileSizeBytes;
                mod.Files.Add(info);

                switch (info.Class)
                {
                    case TextureFormatMath.CompressionClass.Uncompressed:
                        mod.UncompressedFiles++;
                        mod.UncompressedVramBytes += info.VramBytes;
                        uncompressed++;
                        break;
                    case TextureFormatMath.CompressionClass.LegacyCompressed:
                        mod.LegacyCompressedFiles++;
                        legacy++;
                        break;
                    case TextureFormatMath.CompressionClass.OptimalCompressed:
                        mod.OptimalCompressedFiles++;
                        optimal++;
                        break;
                    default:
                        mod.UnknownFiles++;
                        unknown++;
                        break;
                }

                if (info.ParseFailed)
                    parseFailures++;

                var savings = Math.Max(0, info.VramBytes - info.ProjectedVramBytes);
                mod.PotentialSavingsBytes += savings;
                totalSavings += savings;
                totalVram += info.VramBytes;
                totalProjected += info.ProjectedVramBytes;
            }

            snapshot.ByMod = byMod;
            snapshot.TotalFiles = results.Count(r => r != null);
            snapshot.TotalVramBytes = totalVram;
            snapshot.TotalProjectedVramBytes = totalProjected;
            snapshot.TotalPotentialSavingsBytes = totalSavings;
            snapshot.UncompressedFiles = uncompressed;
            snapshot.LegacyCompressedFiles = legacy;
            snapshot.OptimalCompressedFiles = optimal;
            snapshot.UnknownFiles = unknown;
            snapshot.ParseFailures = parseFailures;
            snapshot.ScanElapsedMs = (int)Math.Min(int.MaxValue, sw.ElapsedMilliseconds);

            _snapshot = snapshot;
            ScanProgress = 1.0;
            try { _logger.LogDebug("Texture inventory scan completed: files={files}, mods={mods}, elapsedMs={elapsed}, totalVramMB={vramMB}, potentialSavingsMB={saveMB}",
                snapshot.TotalFiles, byMod.Count, snapshot.ScanElapsedMs, totalVram / (1024 * 1024), totalSavings / (1024 * 1024)); } catch { }
            try { OnInventoryUpdated?.Invoke(); } catch { }
        }
        catch (Exception ex)
        {
            try { _logger.LogDebug(ex, "Texture inventory scan failed"); } catch { }
        }
        return snapshot;
    }

    private TextureFileInfo? ParseFileCached(string modKey, string path, CancellationToken token)
    {
        long size = 0;
        DateTime writeUtc = DateTime.MinValue;
        try
        {
            var fi = new FileInfo(path);
            if (!fi.Exists)
                return null;
            size = fi.Length;
            writeUtc = fi.LastWriteTimeUtc;
        }
        catch { return null; }

        if (_fileCache.TryGetValue(path, out var cached)
            && cached.SizeBytes == size && cached.WriteUtc == writeUtc && cached.Info != null)
        {
            return cached.Info with { ModKey = modKey };
        }

        var info = ParseFile(modKey, path, size, token);
        if (info != null)
        {
            _fileCache[path] = new CachedFileEntry { SizeBytes = size, WriteUtc = writeUtc, Info = info };
        }
        return info;
    }

    private TextureFileInfo? ParseFile(string modKey, string path, long sizeBytes, CancellationToken token)
    {
        try
        {
            var isDds = path.EndsWith(".dds", StringComparison.OrdinalIgnoreCase);
            using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
            Span<byte> header = stackalloc byte[160];
            var read = stream.Read(header);
            if (read < 20)
                return FailedInfo(modKey, path, sizeBytes, isDds);

            var headerInfo = isDds
                ? TextureFormatMath.ParseDdsHeader(header.Slice(0, read))
                : TextureFormatMath.ParseTexHeader(header.Slice(0, read));

            if (!headerInfo.IsValid)
                return FailedInfo(modKey, path, sizeBytes, isDds);

            var width = headerInfo.Width;
            var height = headerInfo.Height;
            var mipCount = headerInfo.MipCount <= 0 ? 1 : headerInfo.MipCount;
            var format = headerInfo.Format;

            var vram = TextureFormatMath.ComputeVramBytes(format, width, height, mipCount);
            var projected = TextureFormatMath.ComputeProjectedBytes(format, width, height, mipCount);

            return new TextureFileInfo(
                FullPath: path,
                ModKey: modKey,
                Width: width,
                Height: height,
                MipCount: mipCount,
                Class: format.Class,
                FormatName: format.Name,
                FileSizeBytes: sizeBytes,
                VramBytes: vram,
                ProjectedVramBytes: projected,
                IsDds: isDds,
                ParseFailed: false);
        }
        catch (OperationCanceledException) { throw; }
        catch (Exception ex)
        {
            try { _logger.LogTrace(ex, "Inventory parse failed for {path}", path); } catch { }
            return null;
        }
    }

    private static TextureFileInfo FailedInfo(string modKey, string path, long sizeBytes, bool isDds)
    {
        return new TextureFileInfo(
            FullPath: path,
            ModKey: modKey,
            Width: 0,
            Height: 0,
            MipCount: 0,
            Class: TextureFormatMath.CompressionClass.Unknown,
            FormatName: "Unknown",
            FileSizeBytes: sizeBytes,
            VramBytes: sizeBytes,
            ProjectedVramBytes: sizeBytes,
            IsDds: isDds,
            ParseFailed: true);
    }

    public void Dispose()
    {
        lock (_scanLock)
        {
            if (_disposed)
                return;
            _disposed = true;
        }
        try { _disposeCts.Cancel(); } catch { }
        try { _disposeCts.Dispose(); } catch { }
    }

    private sealed class CachedFileEntry
    {
        public long SizeBytes;
        public DateTime WriteUtc;
        public TextureFileInfo? Info;
    }
}

public sealed record TextureFileInfo(
    string FullPath,
    string ModKey,
    int Width,
    int Height,
    int MipCount,
    TextureFormatMath.CompressionClass Class,
    string FormatName,
    long FileSizeBytes,
    long VramBytes,
    long ProjectedVramBytes,
    bool IsDds,
    bool ParseFailed);

public sealed class ModInventory
{
    public string ModKey { get; set; } = string.Empty;
    public int FileCount { get; set; }
    public long VramBytes { get; set; }
    public long ProjectedVramBytes { get; set; }
    public long FileSizeBytes { get; set; }
    public long UncompressedVramBytes { get; set; }
    public long PotentialSavingsBytes { get; set; }
    public int UncompressedFiles { get; set; }
    public int LegacyCompressedFiles { get; set; }
    public int OptimalCompressedFiles { get; set; }
    public int UnknownFiles { get; set; }
    public List<TextureFileInfo> Files { get; } = new();
}

public sealed class InventorySnapshot
{
    public DateTime CreatedUtc { get; set; }
    public IReadOnlyDictionary<string, ModInventory> ByMod { get; set; } = new Dictionary<string, ModInventory>(StringComparer.OrdinalIgnoreCase);
    public int TotalFiles { get; set; }
    public long TotalVramBytes { get; set; }
    public long TotalProjectedVramBytes { get; set; }
    public long TotalPotentialSavingsBytes { get; set; }
    public int UncompressedFiles { get; set; }
    public int LegacyCompressedFiles { get; set; }
    public int OptimalCompressedFiles { get; set; }
    public int UnknownFiles { get; set; }
    public int ParseFailures { get; set; }
    public int ScanElapsedMs { get; set; }
}
