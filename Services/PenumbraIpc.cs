using Dalamud.Game.ClientState.Conditions;
using Dalamud.Plugin;
using Dalamud.Plugin.Services;
using Microsoft.Extensions.Logging;
using Penumbra.Api.Enums;
using Penumbra.Api.IpcSubscribers;
using System;
using System.IO;
using System.Linq;
using System.Collections.Generic;
using ShrinkU.Helpers;
using System.Threading;
using System.Threading.Tasks;
using System.Text.Json;
using System.Reflection;

namespace ShrinkU.Services;

public sealed class PenumbraIpc : IDisposable
{
    private readonly IDalamudPluginInterface _pi;
    private readonly ILogger _logger;
    private readonly object _gameInteropLock = new();
    private IFramework? _framework;
    private IClientState? _clientState;
    private IObjectTable? _objectTable;
    private ICondition? _condition;

    private static readonly HashSet<string> NonModRootFolderNames = new(StringComparer.OrdinalIgnoreCase)
    {
        "Entries",
        "Meta",
    };

    internal static bool ShouldSkipModRootFolder(string? folderName)
    {
        if (string.IsNullOrWhiteSpace(folderName))
            return true;
        if (folderName.StartsWith(".", StringComparison.Ordinal))
            return true;
        return NonModRootFolderNames.Contains(folderName);
    }

    private readonly GetEnabledState _penumbraEnabled;
    private readonly GetModDirectory _penumbraResolveModDir;
    private readonly ConvertTextureFile _penumbraConvertTextureFile;
    private readonly RedrawObject _penumbraRedraw;
    private readonly GetPlayerResourcePaths _penumbraGetPlayerResourcePaths;
    private readonly ResolvePlayerPathsAsync _penumbraResolvePlayerPaths;
    private readonly GetCollections _penumbraGetCollections;
    private readonly GetCollection _penumbraGetCollection;
    private readonly GetAllModSettings _penumbraGetAllModSettings;
    private readonly GetModList _penumbraGetModList;
    private readonly GetModPath _penumbraGetModPath;
    private readonly Penumbra.Api.IpcSubscribers.SetModPath? _penumbraSetModPath;
    private readonly OpenMainWindow _penumbraOpenMainWindow;
    private readonly CloseMainWindow _penumbraCloseMainWindow;
    private readonly Penumbra.Api.IpcSubscribers.AddMod _penumbraAddMod;
    private readonly object? _penumbraDeleteMod;

    // Event subscribers (disposed with plugin lifetime)
    private readonly IDisposable? _subModAdded;
    private readonly IDisposable? _subModDeleted;
    private readonly IDisposable? _subModMoved;
    private readonly IDisposable? _subModSettingChanged;
    private readonly IDisposable? _subEnabledChange;
    private readonly IDisposable? _subInitialized;
    private readonly IDisposable? _subDisposed;
    private readonly IDisposable? _subGameObjectRedrawn;
    private readonly IDisposable? _subPostEnabledDraw;
    private CancellationTokenSource? _pathWatchCts;
    private Task? _pathWatchTask;
    private Dictionary<string, string> _lastPaths = new(StringComparer.OrdinalIgnoreCase);
    private readonly object _modSettingLogLock = new();
    private CancellationTokenSource? _modSettingLogDebounceCts;
    private int _modSettingLogBurstCount = 0;
    private ModSettingChange _modSettingLogLastChange = default;
    private string _modSettingLogLastDir = string.Empty;
    private readonly object _groupedScanLock = new();
    private Dictionary<string, List<string>>? _groupedScanCache;
    private DateTime _groupedScanCacheUtc = DateTime.MinValue;
    private string _groupedScanCacheRoot = string.Empty;
    private Task<Dictionary<string, List<string>>>? _groupedScanInFlight;
    private static readonly TimeSpan s_groupedScanCacheTtl = TimeSpan.FromSeconds(30);
    private readonly object _modMetaCacheLock = new();
    private Dictionary<string, string> _modDisplayNameCache = new(StringComparer.OrdinalIgnoreCase);
    private DateTime _modDisplayNameCacheUtc = DateTime.MinValue;
    private Dictionary<string, List<string>> _modTagsCache = new(StringComparer.OrdinalIgnoreCase);
    private Dictionary<string, long> _modTagsMetaStampCache = new(StringComparer.OrdinalIgnoreCase);
    private DateTime _modTagsCacheUtc = DateTime.MinValue;
    private static readonly TimeSpan s_modTagsCacheFastTtl = TimeSpan.FromSeconds(2);
    private readonly object _modMetaSaveDebounceLock = new();
    private CancellationTokenSource? _modMetaSaveCts;
    private readonly object _modMetadataSourceLogLock = new();
    private readonly Dictionary<string, string> _modMetadataSourceLast = new(StringComparer.OrdinalIgnoreCase);
    private int _modMetadataAdapterMissingLogged = 0;
    private volatile bool _modMetadataAdapterUnavailable = false;
    private bool? _lastResourceScanReady;

    public PenumbraIpc(IDalamudPluginInterface pi, ILogger logger)
    {
        _pi = pi;
        _logger = logger;

        _penumbraEnabled = new GetEnabledState(pi);
        _penumbraResolveModDir = new GetModDirectory(pi);
        _penumbraConvertTextureFile = new ConvertTextureFile(pi);
        _penumbraRedraw = new RedrawObject(pi);
        _penumbraGetPlayerResourcePaths = new GetPlayerResourcePaths(pi);
        _penumbraResolvePlayerPaths = new ResolvePlayerPathsAsync(pi);
        _penumbraGetCollections = new GetCollections(pi);
        _penumbraGetCollection = new GetCollection(pi);
        _penumbraGetAllModSettings = new GetAllModSettings(pi);
        _penumbraGetModList = new GetModList(pi);
        _penumbraGetModPath = new GetModPath(pi);
        _penumbraOpenMainWindow = new OpenMainWindow(pi);
        _penumbraCloseMainWindow = new CloseMainWindow(pi);
        _penumbraAddMod = new Penumbra.Api.IpcSubscribers.AddMod(pi);
        try { _penumbraSetModPath = new Penumbra.Api.IpcSubscribers.SetModPath(pi); } catch { _penumbraSetModPath = null; }
        try
        {
            var t = Type.GetType("Penumbra.Api.IpcSubscribers.DeleteMod, Penumbra.Api")
                    ?? Type.GetType("Penumbra.Api.IpcSubscribers.RemoveMod, Penumbra.Api");
            _penumbraDeleteMod = t != null ? Activator.CreateInstance(t, pi) : null;
        }
        catch { _penumbraDeleteMod = null; }

        APIAvailable = CheckApi();
        LoadModMetaCache();

        try
        {
            var mvid = typeof(PenumbraIpc).Module?.ModuleVersionId.ToString() ?? "unknown";
            _logger.LogDebug("PenumbraIpc initialized: DIAG-v3 mvid={mvid} instance={id}", mvid, GetHashCode());
        }
        catch { }

        // Subscribe to Penumbra broadcast events for mod and state changes
        try
        {
            _subModAdded = Penumbra.Api.IpcSubscribers.ModAdded.Subscriber(pi, dir =>
            {
                _logger.LogTrace("Penumbra mod added");
                ModAdded?.Invoke(dir);
                ClearGroupedScanCache();
                ClearModMetaCaches();
                _logger.LogTrace("Penumbra ModsChanged broadcast: source=ModAdded");
                ModsChanged?.Invoke();
            });

            _subModDeleted = Penumbra.Api.IpcSubscribers.ModDeleted.Subscriber(pi, dir =>
            {
                _logger.LogTrace("Penumbra mod deleted");
                ModDeleted?.Invoke(dir);
                ClearGroupedScanCache();
                ClearModMetaCaches();
                _logger.LogTrace("Penumbra ModsChanged broadcast: source=ModDeleted");
                ModsChanged?.Invoke();
            });

            _subModMoved = Penumbra.Api.IpcSubscribers.ModMoved.Subscriber(pi, (oldDir, newDir) =>
            {
                _logger.LogTrace("Penumbra mod moved");
                ModMoved?.Invoke(oldDir, newDir);
                ClearGroupedScanCache();
                ClearModMetaCaches();
                // Moving a mod changes its hierarchical path; broadcast ModsChanged so consumers refresh paths
                _logger.LogTrace("Penumbra ModsChanged broadcast: source=ModMoved");
                ModsChanged?.Invoke();
            });

            _subModSettingChanged = Penumbra.Api.IpcSubscribers.ModSettingChanged.Subscriber(pi,
                (change, collectionId, modDir, inherited) =>
                {
                    // Coalesce logs for rapid cascaded ModSettingChanged events from a single toggle.
                    lock (_modSettingLogLock)
                    {
                        try { _modSettingLogDebounceCts?.Cancel(); } catch { }
                        try { _modSettingLogDebounceCts?.Dispose(); } catch { }
                        _modSettingLogDebounceCts = new CancellationTokenSource();
                        var token = _modSettingLogDebounceCts.Token;
                        _modSettingLogBurstCount++;
                        _modSettingLogLastChange = change;
                        _modSettingLogLastDir = modDir;
                        Task.Run(async () =>
                        {
                            try
                            {
                                await Task.Delay(300, token).ConfigureAwait(false);
                                if (token.IsCancellationRequested)
                                    return;
                                var count = _modSettingLogBurstCount;
                                var lastChange = _modSettingLogLastChange;
                                var lastDir = _modSettingLogLastDir;
                                _modSettingLogBurstCount = 0;
                                _logger.LogTrace("Penumbra mod setting changed: {change} x{count}", lastChange, count);
                            }
                            catch (TaskCanceledException) { }
                            catch { }
                        });
                    }
                    InvalidateModMetaCache(modDir);
                    // Forward specific change details to consumers on every event to preserve behavior.
                    ModSettingChanged?.Invoke(change, collectionId, modDir, inherited);
                });

            _subEnabledChange = Penumbra.Api.IpcSubscribers.EnabledChange.Subscriber(pi, enabled =>
            {
                _logger.LogTrace("Penumbra enabled state changed: {enabled}", enabled);
                PenumbraEnabledChanged?.Invoke(enabled);
                // Re-check API availability and mod root when the plugin state changes.
                APIAvailable = CheckApi();
                _logger.LogTrace("Penumbra enabled change processed; no ModsChanged broadcast");
            });

            _subInitialized = Penumbra.Api.IpcSubscribers.Initialized.Subscriber(pi, () =>
            {
                _logger.LogTrace("Penumbra API initialized");
                APIAvailable = CheckApi();
                ClearGroupedScanCache();
                ClearModMetaCaches();
                _logger.LogTrace("Penumbra ModsChanged broadcast: source=Initialized");
                ModsChanged?.Invoke();
                // Start path watcher when API is ready
                StartPathWatcher();
            });

            _subDisposed = Penumbra.Api.IpcSubscribers.Disposed.Subscriber(pi, () =>
            {
                _logger.LogTrace("Penumbra API disposed");
                APIAvailable = false;
                ClearGroupedScanCache();
                ClearModMetaCaches();
                _logger.LogTrace("Penumbra ModsChanged broadcast: source=Disposed");
                ModsChanged?.Invoke();
                // Stop path watcher when API is disposed
                StopPathWatcher();
            });

            // Subscribe to redraws to detect changes of currently used player resources (gear swaps, materials, etc.)
            _subGameObjectRedrawn = Penumbra.Api.IpcSubscribers.GameObjectRedrawn.Subscriber(pi, (ptr, index) =>
            {
                try
                {
                    _logger.LogTrace("Penumbra object redrawn: index={index}", index);
                    try { RawGameObjectRedrawn?.Invoke(ptr, index); } catch { }
                    try { PlayerResourcesChanged?.Invoke(); } catch { }
                }
                catch { }
            });

            try
            {
                _subPostEnabledDraw = Penumbra.Api.IpcSubscribers.PostEnabledDraw.Subscriber(_pi, s => OnPostEnabledDrawInternal(s));
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Failed to subscribe to Penumbra.PostEnabledDraw");
            }
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Failed to subscribe to Penumbra events");
        }

        // If API is already available at construction, start the path watcher.
        if (APIAvailable)
        {
            StartPathWatcher();
        }
    }

    public void ConfigureGameInterop(IFramework framework, IClientState clientState, IObjectTable objectTable, ICondition condition)
    {
        lock (_gameInteropLock)
        {
            if (ReferenceEquals(_framework, framework)
                && ReferenceEquals(_clientState, clientState)
                && ReferenceEquals(_objectTable, objectTable)
                && ReferenceEquals(_condition, condition))
                return;

            if (_framework != null)
            {
                try { _framework.Update -= OnFrameworkUpdate; } catch { }
            }

            _framework = framework;
            _clientState = clientState;
            _objectTable = objectTable;
            _condition = condition;
            _lastResourceScanReady = null;
            _framework.Update += OnFrameworkUpdate;
            _logger.LogDebug("ShrinkU game interop configured for resource scan gating");
        }
    }

    private void OnPostEnabledDrawInternal(string modDirectory)
    {
        try
        {
            PostEnabledDraw?.Invoke(modDirectory);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error in PostEnabledDraw handler");
        }
    }

    public void Dispose()
    {
        IFramework? framework;
        lock (_gameInteropLock)
        {
            framework = _framework;
            _framework = null;
            _clientState = null;
            _objectTable = null;
            _condition = null;
        }
        try { framework?.Update -= OnFrameworkUpdate; } catch { }
        try { _subModAdded?.Dispose(); } catch { }
        try { _subModDeleted?.Dispose(); } catch { }
        try { _subModMoved?.Dispose(); } catch { }
        try { _subModSettingChanged?.Dispose(); } catch { }
        try { _subEnabledChange?.Dispose(); } catch { }
        try { _subInitialized?.Dispose(); } catch { }
        try { _subDisposed?.Dispose(); } catch { }
        try { _subGameObjectRedrawn?.Dispose(); } catch { }
        try { _subPostEnabledDraw?.Dispose(); } catch { }
        try { _modMetaSaveCts?.Cancel(); } catch { }
        try { _modMetaSaveCts?.Dispose(); } catch { }
        _modMetaSaveCts = null;
        try { SaveModMetaCacheNow(); } catch { }
        StopPathWatcher();
        _logger.LogDebug("Penumbra IPC subscribers disposed");
    }

    public bool APIAvailable { get; private set; }
    public string? ModDirectory { get; private set; }

    public enum UsedTextureScanStatus
    {
        Completed,
        GameNotReady,
        FailedOrUnavailable,
    }

    // Event surface for consumers
    public event Action? ModsChanged;
    public event Action<string, string>? ModPathChanged;
    public event Action<string>? ModAdded;
    public event Action<string>? ModDeleted;
    public event Action<string, string>? ModMoved;
    public event Action<bool>? PenumbraEnabledChanged;
    public event Action<ModSettingChange, Guid, string, bool>? ModSettingChanged;
    public event Action<IntPtr, int>? RawGameObjectRedrawn; // low-level event for consumers needing object info
    public event Action? PlayerResourcesChanged; // high-level signal for UI to refresh used-only set
    public event Action? ResourceScanBecameReady;
    public event Action<string>? PostEnabledDraw;

    private bool IsResourceScanReadyUnsafe()
    {
        try
        {
            if (_clientState == null || _condition == null || _objectTable == null)
                return false;
            if (!_clientState.IsLoggedIn)
                return false;
            if (_condition[ConditionFlag.BetweenAreas] || _condition[ConditionFlag.BetweenAreas51])
                return false;
            return _objectTable.LocalPlayer != null;
        }
        catch
        {
            return false;
        }
    }

    private void OnFrameworkUpdate(IFramework framework)
    {
        var ready = IsResourceScanReadyUnsafe();
        var wasReady = _lastResourceScanReady;
        _lastResourceScanReady = ready;
        if (!ready || wasReady == true)
            return;

        try { ResourceScanBecameReady?.Invoke(); }
        catch (Exception ex) { _logger.LogDebug(ex, "Resource scan readiness handler failed"); }
    }

    private async Task<T> RunOnFrameworkThread<T>(Func<T> action)
    {
        var framework = _framework ?? throw new InvalidOperationException("ShrinkU game interop is not configured");
        return await framework.RunOnFrameworkThread(action).ConfigureAwait(false);
    }

    private bool CheckApi()
    {
        try
        {
            var enabled = _penumbraEnabled.Invoke();
            ModDirectory = _penumbraResolveModDir.Invoke();
            _logger.LogDebug("Penumbra API enabled: {enabled}, ModDir: {moddir}", enabled, ModDirectory ?? "<null>");
            return enabled;
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Penumbra API not available");
            return false;
        }
    }

    // Start a lightweight background watcher to detect mod path changes initiated from Penumbra's UI.
    private void StartPathWatcher()
    {
        try
        {
            StopPathWatcher();
            _pathWatchCts = new CancellationTokenSource();
            var token = _pathWatchCts.Token;
            _pathWatchTask = Task.Run(async () =>
            {
                // Initial snapshot
                try
                {
                    _lastPaths = await GetModPathsAsync().ConfigureAwait(false);
                }
                catch { _lastPaths = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase); }

                DateTime lastBroadcastUtc = DateTime.MinValue;
                while (!token.IsCancellationRequested)
                {
                    try
                    {
                        await Task.Delay(2000, token).ConfigureAwait(false);
                        if (token.IsCancellationRequested)
                            break;

                        var current = await GetModPathsAsync().ConfigureAwait(false);
                        bool anyChange = false;
                        bool membershipChanged = false;

                        // Detect moved mods
                        foreach (var kv in current)
                        {
                            var dir = kv.Key;
                            var path = (kv.Value ?? string.Empty).Replace('\\', '/').TrimEnd('/');
                            if (_lastPaths.TryGetValue(dir, out var oldPath))
                            {
                                var oldNorm = (oldPath ?? string.Empty).Replace('\\', '/').TrimEnd('/');
                                if (!string.Equals(oldNorm, path, StringComparison.Ordinal))
                                {
                                    anyChange = true;
                                    InvalidateModMetaCache(dir);
                                    _logger.LogDebug("Penumbra mod path changed (watcher): {dir} : {old} -> {new}", dir, oldPath, path);
                                    try { ModPathChanged?.Invoke(dir, path); } catch { }
                                }
                            }
                            else
                            {
                                anyChange = true;
                                membershipChanged = true;
                                _logger.LogDebug("Penumbra mod path discovered (watcher): {dir} : {new}", dir, path);
                                try { ModPathChanged?.Invoke(dir, path); } catch { }
                            }
                        }

                        // Detect removed mods from snapshot
                        foreach (var dir in _lastPaths.Keys)
                        {
                            if (!current.ContainsKey(dir))
                            {
                                anyChange = true;
                                membershipChanged = true;
                                _logger.LogDebug("Penumbra mod path missing (watcher): {dir} previously {old}", dir, _lastPaths[dir]);
                            }
                        }

                        if (anyChange)
                        {
                            var confirm = await GetModPathsAsync().ConfigureAwait(false);
                            bool confirmed = true;
                            try
                            {
                                if (confirm.Count == current.Count)
                                {
                                    confirmed = confirm.Any(kv =>
                                        {
                                            var p1 = (kv.Value ?? string.Empty).Replace('\\', '/').TrimEnd('/');
                                            var p0 = current.TryGetValue(kv.Key, out var v0) ? (v0 ?? string.Empty).Replace('\\', '/').TrimEnd('/') : string.Empty;
                                            return !string.Equals(p1, p0, StringComparison.Ordinal);
                                        });
                                }
                            }
                            catch { confirmed = true; }
                            var now = DateTime.UtcNow;
                            if (confirmed && (now - lastBroadcastUtc) > TimeSpan.FromSeconds(5))
                            {
                                _lastPaths = confirm;
                                if (membershipChanged)
                                {
                                    ClearGroupedScanCache();
                                    ClearModMetaCaches();
                                    _logger.LogDebug("Penumbra ModsChanged broadcast: source=PathWatcher");
                                    try { ModsChanged?.Invoke(); } catch { }
                                }
                                lastBroadcastUtc = now;
                            }
                            else
                            {
                                _lastPaths = current;
                            }
                        }
                    }
                    catch (TaskCanceledException) { }
                    catch (Exception ex)
                    {
                        _logger.LogDebug(ex, "Path watcher iteration failed");
                    }
                }
            }, token);
            _logger.LogDebug("Penumbra path watcher started");
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Failed to start path watcher");
        }
    }

    private void StopPathWatcher()
    {
        try
        {
            _pathWatchCts?.Cancel();
            _pathWatchCts?.Dispose();
            _pathWatchCts = null;
        }
        catch { }
        _pathWatchTask = null;
        _logger.LogDebug("Penumbra path watcher stopped");
    }

    public async Task ConvertTextureFilesAsync(ILogger logger, Dictionary<string, string[]> textures, IProgress<(string, int)> progress, CancellationToken token, bool redrawAfter = true)
    {
        if (!APIAvailable)
        {
            _logger.LogDebug("Penumbra API unavailable; skipping conversion");
            return;
        }

        var traceTotal = PerfTrace.Step(_logger, "Penumbra Convert total");
        int current = 0;
        foreach (var kvp in textures)
        {
            if (token.IsCancellationRequested)
                break;

            var source = kvp.Key;
            progress.Report((source, ++current));

            try
            {
                var traceOne = PerfTrace.Step(_logger, $"Penumbra Convert {Path.GetFileName(source)}");
                var t = _penumbraConvertTextureFile.Invoke(source, source, TextureType.Bc7Tex, mipMaps: true);
                await t.ConfigureAwait(false);
                traceOne.Dispose();

                if (t.IsCompletedSuccessfully && kvp.Value.Any())
                {
                    foreach (var dup in kvp.Value)
                    {
                        if (token.IsCancellationRequested)
                            break;
                        try
                        {
                            var traceDup = PerfTrace.Step(_logger, $"DupCopy {Path.GetFileName(dup)}");
                            await Task.Run(() => File.Copy(source, dup, overwrite: true), token).ConfigureAwait(false);
                            traceDup.Dispose();
                            _logger.LogDebug("Migrated duplicate {dup}", dup);
                        }
                        catch (Exception ex)
                        {
                            _logger.LogDebug(ex, "Failed to copy duplicate {dup}", dup);
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Conversion failed for {source}", source);
            }

            // Yield control to keep overall UI responsive during long conversions
            await Task.Yield();
        }

        if (redrawAfter)
        {
            try
            {
                _penumbraRedraw.Invoke(0, setting: RedrawType.Redraw);
            }
            catch { }
        }
        traceTotal.Dispose();
    }

    public Task<Dictionary<string, string[]>> ScanModTexturesAsync()
    {
        return Task.Run(() =>
        {
            var trace = PerfTrace.Step(_logger, "Penumbra ScanModTextures total");
            var result = new Dictionary<string, string[]>(StringComparer.OrdinalIgnoreCase);
            try
            {
                if (string.IsNullOrWhiteSpace(ModDirectory) || !Directory.Exists(ModDirectory))
                    { trace.Dispose(); return result; }

                foreach (var file in Directory.EnumerateFiles(ModDirectory!, "*.*", SearchOption.AllDirectories))
                {
                    if (file.EndsWith(".tex", StringComparison.OrdinalIgnoreCase)
                        || file.EndsWith(".dds", StringComparison.OrdinalIgnoreCase))
                    {
                        result[file] = Array.Empty<string>();
                    }
                }
            }
            catch
            {
                // Ignore scan errors
            }
            trace.Dispose();
            return result;
        });
    }

    public Task<Dictionary<string, List<string>>> ScanModTexturesGroupedAsync()
    {
        var modDir = ModDirectory;
        if (string.IsNullOrWhiteSpace(modDir) || !Directory.Exists(modDir))
        {
            return Task.FromResult(new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase));
        }

        var root = Path.GetFullPath(modDir);
        lock (_groupedScanLock)
        {
            if (_groupedScanCache != null &&
                string.Equals(_groupedScanCacheRoot, root, StringComparison.OrdinalIgnoreCase) &&
                DateTime.UtcNow - _groupedScanCacheUtc <= s_groupedScanCacheTtl)
            {
                return Task.FromResult(CloneGroupedScanCache(_groupedScanCache));
            }

            if (_groupedScanInFlight != null)
            {
                return _groupedScanInFlight;
            }

            _groupedScanInFlight = Task.Run(() =>
            {
                var start = DateTime.UtcNow;
                var result = new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase);
                int fileCount = 0;
                try
                {
                    var modDirs = GetModDirectoryKeysForScan();
                    if (modDirs.Count > 0)
                    {
                        fileCount = ScanFilesPerModDirectory(root, modDirs, result);
                    }
                    else
                    {
                        fileCount = ScanFilesByFirstSegmentFallback(root, result);
                    }
                }
                catch
                {
                }
                try
                {
                    var elapsedMs = (int)Math.Round((DateTime.UtcNow - start).TotalMilliseconds);
                    _logger.LogDebug("Grouped texture scan: mods={mods}, files={files}, elapsedMs={elapsed}", result.Count, fileCount, elapsedMs);
                }
                catch { }
                lock (_groupedScanLock)
                {
                    _groupedScanCache = CloneGroupedScanCache(result);
                    _groupedScanCacheUtc = DateTime.UtcNow;
                    _groupedScanCacheRoot = root;
                    _groupedScanInFlight = null;
                }
                return CloneGroupedScanCache(result);
            });
            return _groupedScanInFlight;
        }
    }

    private List<string> GetModDirectoryKeysForScan()
    {
        var modDirs = new List<string>();
        try
        {
            if (!APIAvailable)
                return modDirs;
            foreach (var kv in _penumbraGetModList.Invoke())
            {
                var modDir = kv.Key;
                if (!string.IsNullOrWhiteSpace(modDir) && !ShouldSkipModRootFolder(modDir))
                    modDirs.Add(modDir);
            }
        }
        catch
        {
            modDirs.Clear();
        }
        return modDirs;
    }

    private static string LeafKeyOfModDirectory(string modDir)
    {
        var normalized = (modDir ?? string.Empty).Replace('/', Path.DirectorySeparatorChar)
            .Replace('\\', Path.DirectorySeparatorChar)
            .Trim()
            .TrimEnd(Path.DirectorySeparatorChar);
        if (normalized.Length == 0)
            return string.Empty;
        var lastSep = normalized.LastIndexOf(Path.DirectorySeparatorChar);
        if (lastSep < 0)
            return normalized;
        if (lastSep >= normalized.Length - 1)
            return string.Empty;
        return normalized.Substring(lastSep + 1).Trim();
    }

    private static bool IsTextureFilePath(string file)
    {
        return file.EndsWith(".tex", StringComparison.OrdinalIgnoreCase)
            || file.EndsWith(".dds", StringComparison.OrdinalIgnoreCase);
    }

    private int ScanFilesPerModDirectory(string root, List<string> modDirs, Dictionary<string, List<string>> result)
    {
        int fileCount = 0;
        int uiFilteredFiles = 0;
        int orphanFilteredFiles = 0;
        int uiAffectedMods = 0;
        foreach (var modDir in modDirs)
        {
            var leaf = LeafKeyOfModDirectory(modDir);
            if (leaf.Length == 0)
                continue;
            var absDir = Path.Combine(root, modDir);
            if (!Directory.Exists(absDir))
                continue;
            IEnumerable<string> files;
            try { files = Directory.EnumerateFiles(absDir, "*.*", SearchOption.AllDirectories); }
            catch { continue; }
            // Interface textures (ui/ + common/font/ game paths) and orphan files without any
            // redirection never enter ShrinkU: excluded from every scan, list, counter and
            // inventory number. The full redirection map drives the classification.
            var redirections = Helpers.UiTextureFilter.GetAllRedirections(absDir);
            var modUiFiltered = 0;
            var modOrphanFiltered = 0;
            foreach (var file in files)
            {
                if (!IsTextureFilePath(file))
                    continue;
                if (Helpers.UiTextureFilter.IsExcludedTextureFile(absDir, file, redirections))
                {
                    var rel = Helpers.UiTextureFilterMath.NormalizeLocalPath(Path.GetRelativePath(absDir, file));
                    if (!redirections.ContainsKey(rel) && redirections.Count > 0 && !Helpers.UiTextureFilterMath.IsUiPathByShape(rel))
                        modOrphanFiltered++;
                    else
                        modUiFiltered++;
                    continue;
                }
                if (!result.TryGetValue(leaf, out var list))
                {
                    list = new List<string>();
                    result[leaf] = list;
                }
                list.Add(file);
                fileCount++;
            }
            if (modUiFiltered > 0 || modOrphanFiltered > 0)
            {
                uiAffectedMods++;
                uiFilteredFiles += modUiFiltered;
                orphanFilteredFiles += modOrphanFiltered;
            }
            if (leaf.IndexOf("frost", StringComparison.OrdinalIgnoreCase) >= 0)
                LogUiFilterModDetail(absDir, leaf, redirections);
        }
        if (uiFilteredFiles > 0 || orphanFilteredFiles > 0)
            try { _logger.LogDebug("UiFilter diag: filtered {files} ui/ game-path + {orphans} orphan textures across {mods} mods (scan-level exclusion)", uiFilteredFiles, orphanFilteredFiles, uiAffectedMods); } catch { }
        return fileCount;
    }

    private void LogUiFilterModDetail(string absDir, string leaf, IReadOnlyDictionary<string, string> redirections)
    {
        try
        {
            var byJson = 0;
            var byShape = 0;
            var passed = new List<string>();
            var uiSamples = new List<string>();
            foreach (var file in Directory.EnumerateFiles(absDir, "*.*", SearchOption.AllDirectories))
            {
                if (!IsTextureFilePath(file))
                    continue;
                var rel = Helpers.UiTextureFilterMath.NormalizeLocalPath(Path.GetRelativePath(absDir, file));
                redirections.TryGetValue(rel, out var gamePath);
                if (Helpers.UiTextureFilterMath.ShouldExcludeFile(rel, redirections))
                {
                    if (gamePath != null) byJson++; else byShape++;
                    if (uiSamples.Count < 6)
                        uiSamples.Add(rel + " -> " + (gamePath ?? "(unmapped)"));
                    continue;
                }
                passed.Add(rel + " -> " + (gamePath ?? "(no redirection)"));
            }
            _logger.LogDebug("UiFilter frost-detail: mod={mod} redirections={redir} uiByJson={byJson} uiByShape={byShape} nonUi={nonUi}",
                leaf, redirections.Count, byJson, byShape, passed.Count);
            foreach (var sample in uiSamples)
                _logger.LogDebug("UiFilter frost-ui-sample: {sample}", sample);
            var cap = Math.Min(passed.Count, 80);
            for (var i = 0; i < cap; i++)
                _logger.LogDebug("UiFilter frost-nonui: {file}", passed[i]);
            if (passed.Count > cap)
                _logger.LogDebug("UiFilter frost-nonui: ... +{more} more", passed.Count - cap);
        }
        catch (Exception ex)
        {
            try { _logger.LogDebug("UiFilter frost-detail failed: {err}", ex.Message); } catch { }
        }
    }

    private static int ScanFilesByFirstSegmentFallback(string root, Dictionary<string, List<string>> result)
    {
        int fileCount = 0;
        foreach (var file in Directory.EnumerateFiles(root, "*.*", SearchOption.AllDirectories))
        {
            if (!IsTextureFilePath(file))
                continue;
            var rel = Path.GetRelativePath(root, file);
            var parts = rel.Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
            var modName = parts.Length > 1 ? parts[0] : "<unknown>";
            if (ShouldSkipModRootFolder(modName))
                continue;
            if (!result.TryGetValue(modName, out var list))
            {
                list = new List<string>();
                result[modName] = list;
            }
            list.Add(file);
            fileCount++;
        }
        return fileCount;
    }

    private void ClearGroupedScanCache()
    {
        lock (_groupedScanLock)
        {
            _groupedScanCache = null;
            _groupedScanCacheUtc = DateTime.MinValue;
            _groupedScanCacheRoot = string.Empty;
            _groupedScanInFlight = null;
        }
    }

    private void ClearModMetaCaches()
    {
        lock (_modMetaCacheLock)
        {
            _modDisplayNameCache.Clear();
            _modTagsCache.Clear();
            _modTagsMetaStampCache.Clear();
            _modDisplayNameCacheUtc = DateTime.MinValue;
            _modTagsCacheUtc = DateTime.MinValue;
        }
        lock (_modMetadataSourceLogLock)
        {
            _modMetadataSourceLast.Clear();
        }
    }

    private void InvalidateModMetaCache(string? modDirectory)
    {
        if (string.IsNullOrWhiteSpace(modDirectory))
            return;

        var modKey = modDirectory.Trim();
        lock (_modMetaCacheLock)
        {
            _modDisplayNameCache.Remove(modKey);
            _modTagsCache.Remove(modKey);
            _modTagsMetaStampCache.Remove(modKey);
            _modDisplayNameCacheUtc = DateTime.MinValue;
            _modTagsCacheUtc = DateTime.MinValue;
        }
        lock (_modMetadataSourceLogLock)
        {
            _modMetadataSourceLast.Remove(modKey);
        }
    }

    private string GetModMetaCachePath()
    {
        try
        {
            var cfgDir = _pi.ConfigDirectory?.FullName ?? string.Empty;
            if (!string.IsNullOrWhiteSpace(cfgDir))
            {
                Directory.CreateDirectory(cfgDir);
                return Path.Combine(cfgDir, "ShrinkU.mod_meta_cache.json");
            }
        }
        catch { }

        try
        {
            var fallback = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData), "XIVLauncher", "pluginConfigs");
            Directory.CreateDirectory(fallback);
            return Path.Combine(fallback, "ShrinkU.mod_meta_cache.json");
        }
        catch
        {
            return string.Empty;
        }
    }

    private static string NormalizeRootPath(string path)
    {
        try
        {
            if (string.IsNullOrWhiteSpace(path))
                return string.Empty;
            return Path.GetFullPath(path).Replace('/', '\\').TrimEnd('\\');
        }
        catch
        {
            return path ?? string.Empty;
        }
    }

    private void LoadModMetaCache()
    {
        try
        {
            var path = GetModMetaCachePath();
            if (string.IsNullOrWhiteSpace(path) || !File.Exists(path))
                return;
            var json = File.ReadAllText(path);
            var file = JsonSerializer.Deserialize<ModMetaCacheFile>(json, new JsonSerializerOptions { PropertyNameCaseInsensitive = true });
            if (file == null)
                return;

            var currentRoot = NormalizeRootPath(ModDirectory ?? string.Empty);
            var savedRoot = NormalizeRootPath(file.ModRootPath ?? string.Empty);
            if (!string.IsNullOrWhiteSpace(currentRoot) && !string.IsNullOrWhiteSpace(savedRoot)
                && !string.Equals(currentRoot, savedRoot, StringComparison.OrdinalIgnoreCase))
                return;

            lock (_modMetaCacheLock)
            {
                _modDisplayNameCache = new Dictionary<string, string>(file.DisplayNames ?? new Dictionary<string, string>(), StringComparer.OrdinalIgnoreCase);
                _modTagsCache = new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase);
                foreach (var kv in file.TagsByMod ?? new Dictionary<string, List<string>>())
                    _modTagsCache[kv.Key] = kv.Value != null ? new List<string>(kv.Value) : new List<string>();
                _modTagsMetaStampCache = new Dictionary<string, long>(file.TagMetaStamps ?? new Dictionary<string, long>(), StringComparer.OrdinalIgnoreCase);
                _modDisplayNameCacheUtc = DateTime.UtcNow;
                _modTagsCacheUtc = DateTime.UtcNow;
            }
        }
        catch { }
    }

    private void ScheduleSaveModMetaCache()
    {
        lock (_modMetaSaveDebounceLock)
        {
            try { _modMetaSaveCts?.Cancel(); } catch { }
            try { _modMetaSaveCts?.Dispose(); } catch { }
            _modMetaSaveCts = new CancellationTokenSource();
            var token = _modMetaSaveCts.Token;
            Task.Run(async () =>
            {
                try
                {
                    await Task.Delay(500, token).ConfigureAwait(false);
                    if (token.IsCancellationRequested)
                        return;
                    SaveModMetaCacheNow();
                }
                catch (TaskCanceledException) { }
                catch { }
            }, token);
        }
    }

    private void SaveModMetaCacheNow()
    {
        try
        {
            var path = GetModMetaCachePath();
            if (string.IsNullOrWhiteSpace(path))
                return;

            Dictionary<string, string> names;
            Dictionary<string, List<string>> tags;
            Dictionary<string, long> stamps;
            lock (_modMetaCacheLock)
            {
                names = new Dictionary<string, string>(_modDisplayNameCache, StringComparer.OrdinalIgnoreCase);
                tags = new Dictionary<string, List<string>>(_modTagsCache.Count, StringComparer.OrdinalIgnoreCase);
                foreach (var kv in _modTagsCache)
                    tags[kv.Key] = kv.Value != null ? new List<string>(kv.Value) : new List<string>();
                stamps = new Dictionary<string, long>(_modTagsMetaStampCache, StringComparer.OrdinalIgnoreCase);
            }

            var file = new ModMetaCacheFile
            {
                SchemaVersion = 1,
                ModRootPath = NormalizeRootPath(ModDirectory ?? string.Empty),
                SavedUtc = DateTime.UtcNow,
                DisplayNames = names,
                TagsByMod = tags,
                TagMetaStamps = stamps,
            };

            var tmp = path + ".tmp";
            var json = JsonSerializer.Serialize(file, new JsonSerializerOptions { WriteIndented = true });
            File.WriteAllText(tmp, json);
            if (File.Exists(path))
                File.Replace(tmp, path, null);
            else
                File.Move(tmp, path);
        }
        catch { }
    }

    private static long GetMetaStamp(string metaPath)
    {
        try
        {
            if (!File.Exists(metaPath))
                return -1;
            var fi = new FileInfo(metaPath);
            return fi.LastWriteTimeUtc.Ticks ^ fi.Length;
        }
        catch
        {
            return -1;
        }
    }

    private static Dictionary<string, List<string>> CloneGroupedScanCache(Dictionary<string, List<string>> source)
    {
        var copy = new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase);
        foreach (var kvp in source)
        {
            copy[kvp.Key] = kvp.Value != null ? new List<string>(kvp.Value) : new List<string>();
        }
        return copy;
    }

    public Task<Dictionary<string, string>> GetModDisplayNamesAsync()
    {
        var map = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        try
        {
            if (APIAvailable)
            {
                try
                {
                    var list = _penumbraGetModList.Invoke();
                    foreach (var kv in list)
                    {
                        var folderName = kv.Key ?? string.Empty;
                        if (ShouldSkipModRootFolder(folderName))
                            continue;
                        map[folderName] = string.IsNullOrWhiteSpace(kv.Value) ? folderName : kv.Value;
                    }
                    lock (_modMetaCacheLock)
                    {
                        _modDisplayNameCache = new Dictionary<string, string>(map, StringComparer.OrdinalIgnoreCase);
                        _modDisplayNameCacheUtc = DateTime.UtcNow;
                    }
                    ScheduleSaveModMetaCache();
                    return Task.FromResult(map);
                }
                catch { }
            }

            lock (_modMetaCacheLock)
            {
                if (_modDisplayNameCache.Count > 0)
                {
                    return Task.FromResult(new Dictionary<string, string>(_modDisplayNameCache, StringComparer.OrdinalIgnoreCase));
                }
            }

            if (string.IsNullOrWhiteSpace(ModDirectory) || !Directory.Exists(ModDirectory))
                return Task.FromResult(map);

            var root = Path.GetFullPath(ModDirectory!);
            foreach (var dir in Directory.EnumerateDirectories(root, "*", SearchOption.TopDirectoryOnly))
            {
                var folderName = Path.GetFileName(dir);
                if (ShouldSkipModRootFolder(folderName))
                    continue;
                map[folderName] = folderName;
            }
            lock (_modMetaCacheLock)
            {
                _modDisplayNameCache = new Dictionary<string, string>(map, StringComparer.OrdinalIgnoreCase);
                _modDisplayNameCacheUtc = DateTime.UtcNow;
            }
            ScheduleSaveModMetaCache();
        }
        catch
        {
        }
        return Task.FromResult(map);
    }

    public Dictionary<string, string> GetModList()
    {
        try
        {
            var list = _penumbraGetModList.Invoke();
            var normalized = new Dictionary<string, string>(list.Count, StringComparer.OrdinalIgnoreCase);
            foreach (var kv in list)
            {
                if (ShouldSkipModRootFolder(kv.Key))
                    continue;
                normalized[kv.Key] = string.IsNullOrWhiteSpace(kv.Value) ? kv.Key : kv.Value;
            }
            lock (_modMetaCacheLock)
            {
                _modDisplayNameCache = new Dictionary<string, string>(normalized, StringComparer.OrdinalIgnoreCase);
                _modDisplayNameCacheUtc = DateTime.UtcNow;
            }
            ScheduleSaveModMetaCache();
            return normalized;
        }
        catch
        {
            lock (_modMetaCacheLock)
            {
                if (_modDisplayNameCache.Count > 0)
                {
                    return new Dictionary<string, string>(_modDisplayNameCache, StringComparer.OrdinalIgnoreCase);
                }
            }
            return new Dictionary<string, string>();
        }
    }

    public bool ModExists(string modDirectory)
    {
        try
        {
            if (ShouldSkipModRootFolder(modDirectory))
                return false;
            var list = _penumbraGetModList.Invoke();
            return list.ContainsKey(modDirectory);
        }
        catch
        {
            return false;
        }
    }

    public async Task<bool> WaitForModDeletedAsync(string modDirectory, int timeoutMs = 5000)
    {
        var stop = DateTime.UtcNow.AddMilliseconds(Math.Max(100, timeoutMs));
        while (DateTime.UtcNow < stop)
        {
            if (!ModExists(modDirectory))
                return true;
            try { await Task.Delay(100).ConfigureAwait(false); } catch { }
        }
        return !ModExists(modDirectory);
    }

    public async Task<bool> WaitForModAddedAsync(string modDirectory, int timeoutMs = 5000)
    {
        var stop = DateTime.UtcNow.AddMilliseconds(Math.Max(100, timeoutMs));
        while (DateTime.UtcNow < stop)
        {
            if (ModExists(modDirectory))
                return true;
            try { await Task.Delay(100).ConfigureAwait(false); } catch { }
        }
        return ModExists(modDirectory);
    }

    public async Task<bool> WaitForModPathAsync(string modDirectory, string desiredFullPath, int timeoutMs = 5000)
    {
        if (string.IsNullOrWhiteSpace(desiredFullPath))
            return true;
        var stop = DateTime.UtcNow.AddMilliseconds(Math.Max(100, timeoutMs));
        while (DateTime.UtcNow < stop)
        {
            var (_, fullPath, _, _) = GetModPath(modDirectory);
            if (string.Equals(fullPath ?? string.Empty, desiredFullPath ?? string.Empty, StringComparison.Ordinal))
                return true;
            try { await Task.Delay(100).ConfigureAwait(false); } catch { }
        }
        var (_, finalPath, _, _) = GetModPath(modDirectory);
        return string.Equals(finalPath ?? string.Empty, desiredFullPath ?? string.Empty, StringComparison.Ordinal);
    }

    // Retrieve Penumbra's hierarchical mod paths (category folders) for each mod directory.
    public Task<Dictionary<string, string>> GetModPathsAsync()
    {
        var paths = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (!APIAvailable)
            return Task.FromResult(paths);

        try
        {
            var list = _penumbraGetModList.Invoke();
            foreach (var kv in list)
            {
                var modDir = kv.Key;
                if (ShouldSkipModRootFolder(modDir))
                    continue;
                var modName = kv.Value ?? string.Empty;
                try
                {
                    var tuple = _penumbraGetModPath.Invoke(modDir, modName);
                    var fullPath = tuple.Item2 ?? string.Empty;
                    paths[modDir] = fullPath;
                }
                catch
                {
                    // If IPC fails for a specific mod, fall back to empty path
                    paths[modDir] = string.Empty;
                }
            }
        }
        catch
        {
            // If IPC is unavailable, return empty map
        }

        return Task.FromResult(paths);
    }

    public record ModMetadata(string Name, string? Author, string? Version, string? Description, string? Website, string Source = "unknown", string? ImagePath = null);

    public Task<ModMetadata?> GetModMetadataAsync(string modDirectory)
    {
        try
        {
            var fromApi = TryGetModMetadataFromApiAdapter(modDirectory, out var apiReason);
            if (fromApi != null)
            {
                LogMetadataSource(modDirectory, fromApi.Source, apiReason);
                var apiDir = ResolveModDirectoryAbsolutePath(modDirectory);
                var apiImage = apiDir == null ? null : ResolveModImagePath(apiDir);
                return Task.FromResult<ModMetadata?>(apiImage == null ? fromApi : fromApi with { ImagePath = apiImage });
            }
            if (string.Equals(apiReason, "adapter-type-missing", StringComparison.Ordinal))
            {
                _modMetadataAdapterUnavailable = true;
                if (Interlocked.Exchange(ref _modMetadataAdapterMissingLogged, 1) == 0)
                    _logger.LogDebug("Mod metadata API adapter is unavailable in this Penumbra.Api build; metadata falls back to file/state paths.");
            }
            else
            {
                LogMetadataSource(modDirectory, "api-miss", apiReason);
            }

            var dir = ResolveModDirectoryAbsolutePath(modDirectory);
            if (string.IsNullOrWhiteSpace(dir) || !Directory.Exists(dir))
            {
                LogMetadataSource(modDirectory, "none", "mod-folder-missing-under-root");
                return Task.FromResult<ModMetadata?>(null);
            }

            var metaPath = Path.Combine(dir, "meta.json");
            if (!File.Exists(metaPath))
            {
                LogMetadataSource(modDirectory, "none", "meta-json-missing");
                return Task.FromResult<ModMetadata?>(null);
            }

            using var s = File.OpenRead(metaPath);
            using var doc = JsonDocument.Parse(s);
            var rootEl = doc.RootElement;
            
            var name = rootEl.TryGetProperty("Name", out var pName) ? pName.GetString() ?? string.Empty : string.Empty;
            var author = rootEl.TryGetProperty("Author", out var pAuthor) ? pAuthor.GetString() : null;
            var version = rootEl.TryGetProperty("Version", out var pVersion) ? pVersion.GetString() : null;
            var description = rootEl.TryGetProperty("Description", out var pDesc) ? pDesc.GetString() : null;
            var website = rootEl.TryGetProperty("Website", out var pWeb) ? pWeb.GetString() : null;

            var image = rootEl.TryGetProperty("Image", out var pImage) ? pImage.GetString() : null;
            var result = new ModMetadata(name, author, version, description, website,
                "meta.json-fallback", ResolveModImagePath(dir, image));
            if (!_modMetadataAdapterUnavailable)
                LogMetadataSource(modDirectory, result.Source, "api-unavailable-or-miss");
            return Task.FromResult<ModMetadata?>(result);
        }
        catch (Exception ex)
        {
            LogMetadataSource(modDirectory, "error", ex.GetType().Name);
            return Task.FromResult<ModMetadata?>(null);
        }
    }

    private ModMetadata? TryGetModMetadataFromApiAdapter(string modDirectory, out string reason)
    {
        reason = "unknown";
        if (string.IsNullOrWhiteSpace(modDirectory))
        {
            reason = "invalid-mod-directory";
            return null;
        }

        object? listRoot = null;
        object? listObj = null;
        try
        {
            var adapterType = Type.GetType("Penumbra.Api.IpcSubscribers.GetModListAdapter, Penumbra.Api");
            if (adapterType == null)
            {
                reason = "adapter-type-missing";
                return null;
            }
            var adapter = Activator.CreateInstance(adapterType, _pi);
            if (adapter == null)
            {
                reason = "adapter-create-failed";
                return null;
            }
            var invoke = adapterType.GetMethod("Invoke");
            if (invoke == null)
            {
                reason = "adapter-invoke-missing";
                return null;
            }
            listRoot = invoke.Invoke(adapter, null);
            if (listRoot == null)
            {
                reason = "adapter-returned-null";
                return null;
            }

            listObj = listRoot.GetType().GetProperty("Value")?.GetValue(listRoot) ?? listRoot;
            if (listObj == null)
            {
                reason = "adapter-value-null";
                return null;
            }

            var countProp = listObj.GetType().GetProperty("Count");
            if (countProp == null)
            {
                reason = "adapter-count-missing";
                return null;
            }
            var countObj = countProp.GetValue(listObj);
            if (countObj is not int count || count <= 0)
            {
                reason = "adapter-empty-list";
                return null;
            }

            var indexer = listObj.GetType().GetProperty("Item");
            if (indexer == null)
            {
                reason = "adapter-indexer-missing";
                return null;
            }

            for (var i = 0; i < count; i++)
            {
                object? item = null;
                try
                {
                    item = indexer.GetValue(listObj, new object[] { i });
                    if (item == null)
                        continue;
                    var identifier = item.GetType().GetProperty("Identifier")?.GetValue(item)?.ToString() ?? string.Empty;
                    if (!string.Equals(identifier, modDirectory, StringComparison.OrdinalIgnoreCase))
                        continue;
                    var name = item.GetType().GetProperty("Name")?.GetValue(item)?.ToString() ?? string.Empty;
                    var author = item.GetType().GetProperty("Author")?.GetValue(item)?.ToString();
                    var version = item.GetType().GetProperty("Version")?.GetValue(item)?.ToString();
                    var description = item.GetType().GetProperty("Description")?.GetValue(item)?.ToString();
                    var website = item.GetType().GetProperty("Website")?.GetValue(item)?.ToString();
                    reason = "api-adapter-match";
                    return new ModMetadata(name, author, version, description, website, "penumbra-ipc-modlist-adapter");
                }
                catch { }
                finally
                {
                    try { (item as IDisposable)?.Dispose(); } catch { }
                }
            }
            reason = "adapter-no-identifier-match";
            return null;
        }
        catch (Exception ex)
        {
            reason = $"adapter-exception-{ex.GetType().Name}";
            return null;
        }
        finally
        {
            try { (listObj as IDisposable)?.Dispose(); } catch { }
            try { (listRoot as IDisposable)?.Dispose(); } catch { }
        }
    }

    private void LogMetadataSource(string? modDirectory, string source, string detail)
    {
        try
        {
            var mod = string.IsNullOrWhiteSpace(modDirectory) ? "<empty>" : modDirectory!;
            var payload = $"{source}|{detail}";
            lock (_modMetadataSourceLogLock)
            {
                if (_modMetadataSourceLast.TryGetValue(mod, out var prev) && string.Equals(prev, payload, StringComparison.Ordinal))
                    return;
                _modMetadataSourceLast[mod] = payload;
            }
            _logger.LogDebug("Mod metadata source: mod={mod} source={source} detail={detail}", mod, source, detail);
        }
        catch { }
    }

    public Task<string> GetModDisplayNameAsync(string modDirectory)
    {
        var name = modDirectory ?? string.Empty;
        try
        {
            lock (_modMetaCacheLock)
            {
                if (_modDisplayNameCache.TryGetValue(name, out var cachedName) && !string.IsNullOrWhiteSpace(cachedName))
                    return Task.FromResult(cachedName);
            }
            var dir = ResolveModDirectoryAbsolutePath(modDirectory);
            if (string.IsNullOrWhiteSpace(dir) || !Directory.Exists(dir))
                return Task.FromResult(name);
            var metaPath = Path.Combine(dir, "meta.json");
            if (!File.Exists(metaPath))
                return Task.FromResult(name);
            try
            {
                using var s = File.OpenRead(metaPath);
                using var doc = JsonDocument.Parse(s);
                if (doc.RootElement.TryGetProperty("Name", out var nameProp) && nameProp.ValueKind == JsonValueKind.String)
                {
                    var display = nameProp.GetString();
                    var resolved = string.IsNullOrWhiteSpace(display) ? name : display;
                    lock (_modMetaCacheLock)
                    {
                        _modDisplayNameCache[name] = resolved;
                        _modDisplayNameCacheUtc = DateTime.UtcNow;
                    }
                    ScheduleSaveModMetaCache();
                    return Task.FromResult(resolved);
                }
            }
            catch { }
            return Task.FromResult(name);
        }
        catch { return Task.FromResult(name); }
    }

    public Task<List<string>> GetModTagsAsync(string modDirectory)
    {
        var list = new List<string>();
        try
        {
            var modKey = modDirectory ?? string.Empty;
            if (string.IsNullOrWhiteSpace(modKey))
                return Task.FromResult(list);

            var dir = ResolveModDirectoryAbsolutePath(modKey);
            if (string.IsNullOrWhiteSpace(dir) || !Directory.Exists(dir))
                return Task.FromResult(list);
            var metaPath = Path.Combine(dir, "meta.json");
            var stamp = GetMetaStamp(metaPath);
            lock (_modMetaCacheLock)
            {
                if (_modTagsMetaStampCache.TryGetValue(modKey, out var cachedStamp)
                    && cachedStamp == stamp
                    && _modTagsCache.TryGetValue(modKey, out var cachedTags))
                {
                    return Task.FromResult(new List<string>(cachedTags));
                }
            }
            if (File.Exists(metaPath))
            {
                try
                {
                    using var s = File.OpenRead(metaPath);
                    using var doc = JsonDocument.Parse(s);
                    if (doc.RootElement.TryGetProperty("ModTags", out var tagsProp) && tagsProp.ValueKind == JsonValueKind.Array)
                    {
                        foreach (var e in tagsProp.EnumerateArray())
                        {
                            if (e.ValueKind == JsonValueKind.String)
                            {
                                var tag = e.GetString();
                                if (!string.IsNullOrWhiteSpace(tag))
                                    list.Add(tag);
                            }
                        }
                    }
                }
                catch { }
            }
            lock (_modMetaCacheLock)
            {
                _modTagsCache[modKey] = new List<string>(list);
                _modTagsMetaStampCache[modKey] = stamp;
                _modTagsCacheUtc = DateTime.UtcNow;
            }
            ScheduleSaveModMetaCache();
        }
        catch { }
        return Task.FromResult(list);
    }

    private string? ResolveModDirectoryAbsolutePath(string? modDirectory)
    {
        if (string.IsNullOrWhiteSpace(modDirectory))
            return null;

        try
        {
            var tuple = GetModPath(modDirectory);
            var fullPath = tuple.FullPath ?? string.Empty;
            if (!string.IsNullOrWhiteSpace(fullPath) && Directory.Exists(fullPath))
                return Path.GetFullPath(fullPath);
        }
        catch { }

        try
        {
            if (string.IsNullOrWhiteSpace(ModDirectory) || !Directory.Exists(ModDirectory))
                return null;
            var root = Path.GetFullPath(ModDirectory!);
            var combined = Path.Combine(root, modDirectory);
            if (Directory.Exists(combined))
                return combined;
        }
        catch { }

        return null;
    }

    /// <summary>Reads the Image entry of meta.json inside <paramref name="modDir"/> and resolves it.</summary>
    private static string? ResolveModImagePath(string modDir)
    {
        try
        {
            var metaPath = Path.Combine(modDir, "meta.json");
            if (!File.Exists(metaPath)) return null;
            using var s = File.OpenRead(metaPath);
            using var doc = JsonDocument.Parse(s);
            var image = doc.RootElement.TryGetProperty("Image", out var p) ? p.GetString() : null;
            return ResolveModImagePath(modDir, image);
        }
        catch
        {
            return null;
        }
    }

    /// <summary>Resolves Penumbra's meta.json Image path relative to the mod directory.</summary>
    private static string? ResolveModImagePath(string modDir, string? image)
    {
        if (string.IsNullOrWhiteSpace(image)) return null;
        if (image.StartsWith("http://", StringComparison.OrdinalIgnoreCase)
            || image.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }
        try
        {
            var full = Path.GetFullPath(Path.Combine(modDir, image));
            var root = Path.GetFullPath(modDir);
            if (!full.StartsWith(root, StringComparison.Ordinal)) return null;
            return File.Exists(full) ? full : null;
        }
        catch
        {
            return null;
        }
    }

    // Get all collections and their names.
    public Task<Dictionary<Guid, string>> GetCollectionsAsync()
    {
        var result = new Dictionary<Guid, string>();
        if (!APIAvailable)
            return Task.FromResult(result);

        try
        {
            result = _penumbraGetCollections.Invoke();
        }
        catch
        {
            // Ignore IPC errors
        }
        return Task.FromResult(result);
    }

    // Get the currently effective collection.
    public Task<(Guid Id, string Name)?> GetCurrentCollectionAsync()
    {
        (Guid, string)? current = null;
        if (!APIAvailable)
            return Task.FromResult(current);

        try
        {
            current = _penumbraGetCollection.Invoke(ApiCollectionType.Current);
        }
        catch
        {
            // Ignore IPC errors
        }
        return Task.FromResult(current);
    }

    // Get enabled state (and priority/inheritance) for all mods in a collection.
    public Task<Dictionary<string, (bool Enabled, int Priority, bool Inherited, bool Temporary)>> GetAllModEnabledStatesAsync(Guid collectionId)
    {
        var result = new Dictionary<string, (bool, int, bool, bool)>(StringComparer.OrdinalIgnoreCase);
        if (!APIAvailable)
            return Task.FromResult(result);

        try
        {
            var tuple = _penumbraGetAllModSettings.Invoke(collectionId, ignoreInheritance: false, ignoreTemporary: false, key: 0);
            var dict = tuple.Item2;
            if (dict != null)
            {
                foreach (var kv in dict)
                {
                    var modDir = kv.Key;
                    var (enabled, priority, _, inherited, temporary) = kv.Value;
                    result[modDir] = (enabled, priority, inherited, temporary);
                }
            }
        }
        catch
        {
            // Ignore IPC errors
        }

        return Task.FromResult(result);
    }

    public Task<List<string>> GetAllModFoldersAsync()
    {
        var start = DateTime.UtcNow;
        var folders = new List<string>();
        try
        {
            // Prefer Penumbra IPC's authoritative mod list to avoid transient/non-mod directories.
            if (APIAvailable)
            {
                try
                {
                    var modList = _penumbraGetModList.Invoke();
                    foreach (var kv in modList)
                    {
                        var modDir = kv.Key;
                        if (!string.IsNullOrWhiteSpace(modDir) && !ShouldSkipModRootFolder(modDir))
                            folders.Add(modDir);
                    }
                    try
                    {
                        var elapsedMs = (int)Math.Round((DateTime.UtcNow - start).TotalMilliseconds);
                        _logger.LogDebug("GetAllModFolders via IPC: count={count}, elapsedMs={elapsed}", folders.Count, elapsedMs);
                    }
                    catch { }
                    return Task.FromResult(folders);
                }
                catch
                {
                    // Fall through to filesystem enumeration if IPC fails
                }
            }

            if (string.IsNullOrWhiteSpace(ModDirectory) || !Directory.Exists(ModDirectory))
                return Task.FromResult(folders);

            var root = Path.GetFullPath(ModDirectory!);
            foreach (var dir in Directory.EnumerateDirectories(root, "*", SearchOption.TopDirectoryOnly))
            {
                var folderName = Path.GetFileName(dir);
                if (!ShouldSkipModRootFolder(folderName))
                    folders.Add(folderName);
            }
        }
        catch
        {
            // Ignore errors
        }
        try
        {
            var elapsedMs = (int)Math.Round((DateTime.UtcNow - start).TotalMilliseconds);
            _logger.LogDebug("GetAllModFolders via FS: count={count}, elapsedMs={elapsed}", folders.Count, elapsedMs);
        }
        catch { }
        return Task.FromResult(folders);
    }

    public Task<Dictionary<string, List<string>>> GetModTagsAsync()
    {
        var tagsByMod = new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase);
        try
        {
            var now = DateTime.UtcNow;
            lock (_modMetaCacheLock)
            {
                if (_modTagsCache.Count > 0 && (now - _modTagsCacheUtc) <= s_modTagsCacheFastTtl)
                {
                    var fast = new Dictionary<string, List<string>>(_modTagsCache.Count, StringComparer.OrdinalIgnoreCase);
                    foreach (var kv in _modTagsCache)
                        fast[kv.Key] = kv.Value != null ? new List<string>(kv.Value) : new List<string>();
                    return Task.FromResult(fast);
                }
            }

            if (string.IsNullOrWhiteSpace(ModDirectory) || !Directory.Exists(ModDirectory))
                return Task.FromResult(tagsByMod);

            Dictionary<string, List<string>> previousTags;
            Dictionary<string, long> previousStamps;
            lock (_modMetaCacheLock)
            {
                previousTags = new Dictionary<string, List<string>>(_modTagsCache.Count, StringComparer.OrdinalIgnoreCase);
                foreach (var kv in _modTagsCache)
                    previousTags[kv.Key] = kv.Value != null ? new List<string>(kv.Value) : new List<string>();
                previousStamps = new Dictionary<string, long>(_modTagsMetaStampCache, StringComparer.OrdinalIgnoreCase);
            }

            var currentStamps = new Dictionary<string, long>(StringComparer.OrdinalIgnoreCase);
            var root = Path.GetFullPath(ModDirectory!);
            foreach (var dir in Directory.EnumerateDirectories(root, "*", SearchOption.TopDirectoryOnly))
            {
                var folderName = Path.GetFileName(dir);
                if (ShouldSkipModRootFolder(folderName))
                    continue;
                var metaPath = Path.Combine(dir, "meta.json");
                var stamp = GetMetaStamp(metaPath);
                currentStamps[folderName] = stamp;

                if (previousStamps.TryGetValue(folderName, out var oldStamp)
                    && oldStamp == stamp
                    && previousTags.TryGetValue(folderName, out var oldTags))
                {
                    tagsByMod[folderName] = oldTags;
                    continue;
                }

                var list = new List<string>();
                if (File.Exists(metaPath))
                {
                    try
                    {
                        using var s = File.OpenRead(metaPath);
                        using var doc = JsonDocument.Parse(s);
                        if (doc.RootElement.TryGetProperty("ModTags", out var tagsProp) && tagsProp.ValueKind == JsonValueKind.Array)
                        {
                            foreach (var e in tagsProp.EnumerateArray())
                            {
                                if (e.ValueKind == JsonValueKind.String)
                                {
                                    var tag = e.GetString();
                                    if (!string.IsNullOrWhiteSpace(tag))
                                        list.Add(tag);
                                }
                            }
                        }
                    }
                    catch
                    {
                    }
                }
                tagsByMod[folderName] = list;
            }

            lock (_modMetaCacheLock)
            {
                _modTagsCache = new Dictionary<string, List<string>>(tagsByMod.Count, StringComparer.OrdinalIgnoreCase);
                foreach (var kv in tagsByMod)
                    _modTagsCache[kv.Key] = kv.Value != null ? new List<string>(kv.Value) : new List<string>();
                _modTagsMetaStampCache = currentStamps;
                _modTagsCacheUtc = DateTime.UtcNow;
            }
            ScheduleSaveModMetaCache();
        }
        catch
        {
            lock (_modMetaCacheLock)
            {
                if (_modTagsCache.Count > 0)
                {
                    var fallback = new Dictionary<string, List<string>>(_modTagsCache.Count, StringComparer.OrdinalIgnoreCase);
                    foreach (var kv in _modTagsCache)
                        fallback[kv.Key] = kv.Value != null ? new List<string>(kv.Value) : new List<string>();
                    return Task.FromResult(fallback);
                }
            }
        }
        return Task.FromResult(tagsByMod);
    }

    private sealed class ModMetaCacheFile
    {
        public int SchemaVersion { get; set; } = 1;
        public string ModRootPath { get; set; } = string.Empty;
        public DateTime SavedUtc { get; set; } = DateTime.MinValue;
        public Dictionary<string, string> DisplayNames { get; set; } = new(StringComparer.OrdinalIgnoreCase);
        public Dictionary<string, List<string>> TagsByMod { get; set; } = new(StringComparer.OrdinalIgnoreCase);
        public Dictionary<string, long> TagMetaStamps { get; set; } = new(StringComparer.OrdinalIgnoreCase);
    }

    public void RedrawPlayer()
    {
        if (!APIAvailable)
            return;
        try
        {
            _penumbraRedraw.Invoke(0, setting: RedrawType.Redraw);
        }
        catch
        {
            // Ignore redraw errors
        }
    }

    public void OpenModInPenumbra(string modDirectory, string modName)
    {
        if (!APIAvailable)
            return;
        try
        {
            _penumbraOpenMainWindow.Invoke(TabType.Mods, modDirectory ?? string.Empty, modName ?? string.Empty);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Failed to open Penumbra window for mod {modDirectory}", modDirectory);
        }
    }

    public void ClosePenumbraWindow()
    {
        if (!APIAvailable)
            return;
        try
        {
            _penumbraCloseMainWindow.Invoke();
        }
        catch { }
    }

    public bool AddModDirectory(string modFolderName)
    {
        try
        {
            if (!APIAvailable)
                return false;
            if (string.IsNullOrWhiteSpace(modFolderName))
                return false;
            var result = _penumbraAddMod.Invoke(modFolderName);
            try { _logger.LogDebug("Penumbra AddMod result for {mod}: {result}", modFolderName, result); } catch { }
            if (result == Penumbra.Api.Enums.PenumbraApiEc.Success)
            {
                try { ClearGroupedScanCache(); } catch { }
                try { ClearModMetaCaches(); } catch { }
            }
            return result == Penumbra.Api.Enums.PenumbraApiEc.Success;
        }
        catch
        {
            return false;
        }
    }

    public bool RemoveModDirectory(string modFolderName)
    {
        try
        {
            if (!APIAvailable)
                return false;
            if (string.IsNullOrWhiteSpace(modFolderName))
                return false;
            if (_penumbraDeleteMod == null)
                return false;
            var t = _penumbraDeleteMod.GetType();
            var m = t.GetMethod("Invoke");
            if (m == null)
                return false;
            var result = m.Invoke(_penumbraDeleteMod, new object[] { modFolderName, string.Empty });
            try { _logger.LogDebug("Penumbra DeleteMod result for {mod}: {result}", modFolderName, result); } catch { }
            if (result != null && result.ToString() == Penumbra.Api.Enums.PenumbraApiEc.Success.ToString())
            {
                try { ClearGroupedScanCache(); } catch { }
                try { ClearModMetaCaches(); } catch { }
            }
            return result != null && result.ToString() == Penumbra.Api.Enums.PenumbraApiEc.Success.ToString();
        }
        catch
        {
            return false;
        }
    }

    public (Penumbra.Api.Enums.PenumbraApiEc, string FullPath, bool FullDefault, bool NameDefault) GetModPath(string modDirectory)
    {
        try
        {
            var modName = string.Empty;
            try
            {
                var list = _penumbraGetModList.Invoke();
                if (list != null && list.TryGetValue(modDirectory, out var name))
                    modName = name ?? string.Empty;
            }
            catch { }
            var tuple = _penumbraGetModPath.Invoke(modDirectory, modName);
            return tuple;
        }
        catch
        {
            return (Penumbra.Api.Enums.PenumbraApiEc.ModMissing, string.Empty, true, true);
        }
    }

    public bool SetModPath(string modDirectory, string fullPath)
    {
        try
        {
            if (_penumbraSetModPath == null)
                return false;
            var ec = _penumbraSetModPath.Invoke(modDirectory, fullPath, "");
            if (ec == Penumbra.Api.Enums.PenumbraApiEc.Success)
            {
                try { ClearGroupedScanCache(); } catch { }
                try { ClearModMetaCaches(); } catch { }
            }
            return ec == Penumbra.Api.Enums.PenumbraApiEc.Success;
        }
        catch
        {
            return false;
        }
    }

    public void NudgeModDetection(string modFolderName)
    {
        try
        {
            if (!APIAvailable)
                return;
            var root = ModDirectory ?? string.Empty;
            if (string.IsNullOrWhiteSpace(root) || string.IsNullOrWhiteSpace(modFolderName))
                return;
            var modPath = System.IO.Path.Combine(root, modFolderName);
            if (!Directory.Exists(modPath))
                return;
            var metaPath = System.IO.Path.Combine(modPath, "meta.json");
            if (File.Exists(metaPath))
            {
                try
                {
                    var bytes = File.ReadAllBytes(metaPath);
                    File.WriteAllBytes(metaPath, bytes);
                    try { File.SetLastWriteTimeUtc(metaPath, DateTime.UtcNow); } catch { }
                }
                catch
                {
                }
            }
            
            try { Directory.SetLastWriteTimeUtc(modPath, DateTime.UtcNow); } catch { }
            
            try { ClearModMetaCaches(); } catch { }
            try { var _ = GetModPathsAsync(); } catch { }
            try { ModsChanged?.Invoke(); } catch { }
        }
        catch
        {
        }
    }

    public async Task<HashSet<string>> GetCurrentlyUsedTextureModPathsAsync()
    {
        var scan = await GetCurrentlyUsedTextureModPathsDetailedAsync().ConfigureAwait(false);
        return scan.TexturePaths;
    }

    public async Task<(UsedTextureScanStatus Status, HashSet<string> TexturePaths)> GetCurrentlyUsedTextureModPathsDetailedAsync()
    {
        var result = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        if (!APIAvailable || string.IsNullOrWhiteSpace(ModDirectory) || !Directory.Exists(ModDirectory))
            return (UsedTextureScanStatus.FailedOrUnavailable, result);

        try
        {
            var root = Path.GetFullPath(ModDirectory!);
            var scanWasReady = false;
            var playerResources = await RunOnFrameworkThread(() =>
            {
                if (!IsResourceScanReadyUnsafe())
                    return null;
                scanWasReady = true;
                return _penumbraGetPlayerResourcePaths.Invoke();
            }).ConfigureAwait(false);
            if (!scanWasReady)
            {
                _logger.LogDebug("Skipping currently used texture scan: character is not ready or a loading screen is active");
                return (UsedTextureScanStatus.GameNotReady, result);
            }
            if (playerResources == null || playerResources.Count == 0)
                return (UsedTextureScanStatus.FailedOrUnavailable, result);

            var gamePaths = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var kv in playerResources)
            {
                var dict = kv.Value;
                if (dict == null) continue;
                foreach (var set in dict.Values)
                {
                    foreach (var path in set)
                    {
                        if (path.EndsWith(".tex", StringComparison.OrdinalIgnoreCase)
                         || path.EndsWith(".dds", StringComparison.OrdinalIgnoreCase))
                        {
                            gamePaths.Add(path);
                        }
                    }
                }
            }

            if (gamePaths.Count == 0)
                return (UsedTextureScanStatus.FailedOrUnavailable, result);

            var tuple = await _penumbraResolvePlayerPaths.Invoke(gamePaths.ToArray(), Array.Empty<string>()).ConfigureAwait(false);
            var resolved = tuple.Item1;
            foreach (var p in resolved)
            {
                if (string.IsNullOrWhiteSpace(p))
                    continue;
                var full = Path.GetFullPath(p);
                if (full.StartsWith(root, StringComparison.OrdinalIgnoreCase) && File.Exists(full))
                {
                    result.Add(full);
                }
            }

            _logger.LogDebug("Currently used texture scan completed: paths={count}", result.Count);
            return (UsedTextureScanStatus.Completed, result);
        }
        catch (Exception ex) when (ex is TargetInvocationException or InvalidOperationException)
        {
            // Penumbra's IPC provider is registered but still initializing -
            // the next prefetch pass retries; a stack adds nothing here
            _logger.LogDebug("Penumbra player-resource IPC not ready yet ({msg})",
                ex.InnerException?.Message ?? ex.Message);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Failed to get currently used texture paths from Penumbra");
        }

        return (UsedTextureScanStatus.FailedOrUnavailable, result);
    }
}
