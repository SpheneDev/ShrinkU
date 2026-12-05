using Dalamud.Plugin;
using Dalamud.Configuration;
using Microsoft.Extensions.Logging;
using System;
using System.Collections.Generic;
using System.Linq;
using System.IO;
using System.Text.Json;

namespace ShrinkU.Configuration;

public sealed class ShrinkUConfigService : IDisposable
{
    private readonly IDalamudPluginInterface _pi;
    private readonly ILogger _logger;
    private ShrinkUConfig _current = new();
    private FileSystemWatcher? _watcher;
    private FileSystemEventHandler? _watcherFileHandler;
    private RenamedEventHandler? _watcherRenamedHandler;
    private int _disposed;
    // watcher dedupe is static on purpose: hosted inside Sphene AND as a
    // standalone plugin more than one service instance can watch the same
    // file - per-instance debounce would still emit one log line each.
    // The early-return races harmlessly on the timestamp, the lock still
    // serializes the state swap per instance.
    private static DateTime _lastExternalReloadUtc = DateTime.MinValue;
    private readonly object _jsonLock = new();
    private static string? _lastJson;

    public event Action? OnExcludedTagsUpdated;
    public event Action? OnExcludedModsUpdated;

    public ShrinkUConfigService(IDalamudPluginInterface pi, ILogger logger)
    {
        _pi = pi;
        _logger = logger;
        Load();
        SetupWatcher();
    }

    public ShrinkUConfig Current => _current;

    public string GetPluginDataDirectory()
    {
        try
        {
            var cfgDir = _pi.ConfigDirectory?.FullName ?? string.Empty;
            if (!string.IsNullOrWhiteSpace(cfgDir))
            {
                Directory.CreateDirectory(cfgDir);
                return cfgDir;
            }
        }
        catch { }

        var fallback = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData), "XIVLauncher", "pluginConfigs");
        try { Directory.CreateDirectory(fallback); } catch { }
        return fallback;
    }

    public void Dispose()
    {
        if (System.Threading.Interlocked.Exchange(ref _disposed, 1) != 0) return;

        try
        {
            var watcher = _watcher;
            _watcher = null;
            if (watcher != null)
            {
                watcher.EnableRaisingEvents = false;
                if (_watcherFileHandler != null)
                {
                    watcher.Changed -= _watcherFileHandler;
                    watcher.Created -= _watcherFileHandler;
                }
                if (_watcherRenamedHandler != null)
                {
                    watcher.Renamed -= _watcherRenamedHandler;
                }
                watcher.Dispose();
            }
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Failed to dispose ShrinkU configuration watcher");
        }
        finally
        {
            _watcherFileHandler = null;
            _watcherRenamedHandler = null;
            OnExcludedTagsUpdated = null;
            OnExcludedModsUpdated = null;
        }
    }

    public void Save()
    {
        if (System.Threading.Volatile.Read(ref _disposed) != 0) return;

        try
        {
            // Ensure ExcludedModTags are normalized and distinct before persisting
            try
            {
                var tags = _current.ExcludedModTags ?? new List<string>();
                _current.ExcludedModTags = tags
                    .Select(NormalizeTag)
                    .Where(s => s.Length > 0)
                    .Distinct(StringComparer.OrdinalIgnoreCase)
                    .ToList();
            }
            catch { }

            var cfgRoot = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData), "XIVLauncher", "pluginConfigs");
            if (!string.IsNullOrWhiteSpace(cfgRoot))
            {
                try { Directory.CreateDirectory(cfgRoot); } catch { }
                var path = Path.Combine(cfgRoot, "ShrinkU.json");
                try
                {
                    var opts = new JsonSerializerOptions { WriteIndented = true };
                    var json = JsonSerializer.Serialize(_current, opts);
                    File.WriteAllText(path, json);
                    lock (_jsonLock) { _lastJson = json; }
                    _logger.LogDebug("Saved ShrinkU configuration to file: {path}", path);
                    try { OnExcludedModsUpdated?.Invoke(); } catch { }
                }
                catch { }
            }
            else
            {
                // No ConfigDirectory available; skip API save to avoid creating Sphene.json
            }
        }
        catch
        {
            // Swallow to avoid noisy logs
        }
    }

    // Update excluded tags, persist immediately, and notify listeners
    public void UpdateExcludedTags(List<string> tags)
    {
        try
        {
            _current.ExcludedModTags = tags ?? new List<string>();
            Save();
            try { OnExcludedTagsUpdated?.Invoke(); } catch { }
        }
        catch
        {
            // Swallow to avoid noisy logs
        }
    }

    private void Load()
    {
        try
        {
            var cfgRoot = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData), "XIVLauncher", "pluginConfigs");
            var path = string.IsNullOrWhiteSpace(cfgRoot) ? string.Empty : Path.Combine(cfgRoot, "ShrinkU.json");
            bool loadedFromFile = false;
            if (!string.IsNullOrWhiteSpace(path) && File.Exists(path))
            {
                try
                {
                    var json = File.ReadAllText(path);
                    var cfgFile = JsonSerializer.Deserialize<ShrinkUConfig>(json);
                    if (cfgFile != null)
                    {
                        _current = cfgFile;
                        loadedFromFile = true;
                        lock (_jsonLock) { _lastJson = json; }
                        _logger.LogDebug("Loaded ShrinkU configuration from file: {path}", path);
                    }
                }
                catch { }
            }

            if (!loadedFromFile)
            {
                try
                {
                    if (!string.IsNullOrWhiteSpace(path))
                    {
                        var opts = new JsonSerializerOptions { WriteIndented = true };
                        var json = JsonSerializer.Serialize(_current, opts);
                        File.WriteAllText(path, json);
                        lock (_jsonLock) { _lastJson = json; }
                        _logger.LogDebug("Initialized ShrinkU configuration file: {path}", path);
                    }
                }
                catch { }
            }
            // Normalize and deduplicate any existing tags to avoid repeated entries
            try
            {
                var tags = _current.ExcludedModTags ?? new List<string>();
                _current.ExcludedModTags = tags
                    .Select(NormalizeTag)
                    .Where(s => s.Length > 0)
                    .Distinct(StringComparer.OrdinalIgnoreCase)
                    .ToList();
            }
            catch { }
            try
            {
                var mods = _current.ExcludedMods ?? new HashSet<string>();
                var norm = mods
                    .Where(s => !string.IsNullOrWhiteSpace(s))
                    .Select(s => s.Trim())
                    .Distinct(StringComparer.OrdinalIgnoreCase)
                    .ToList();
                _current.ExcludedMods = new HashSet<string>(norm, StringComparer.OrdinalIgnoreCase);
            }
            catch { }
            _logger.LogDebug("Loaded ShrinkU configuration");
        }
        catch
        {
            // Swallow to avoid noisy logs
        }
    }

    private void SetupWatcher()
    {
        try
        {
            var cfgRoot = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData), "XIVLauncher", "pluginConfigs");
            var path = string.IsNullOrWhiteSpace(cfgRoot) ? string.Empty : Path.Combine(cfgRoot, "ShrinkU.json");
            if (string.IsNullOrWhiteSpace(path)) return;
            var dir = Path.GetDirectoryName(path);
            var file = Path.GetFileName(path);
            if (string.IsNullOrWhiteSpace(dir) || string.IsNullOrWhiteSpace(file)) return;
            _watcher = new FileSystemWatcher(dir, file)
            {
                NotifyFilter = NotifyFilters.LastWrite | NotifyFilters.FileName | NotifyFilters.Size,
                EnableRaisingEvents = true,
            };
            _watcherFileHandler = (s, e) => { HandleExternalConfigChange(path); };
            _watcherRenamedHandler = (s, e) => { HandleExternalConfigChange(path); };
            _watcher.Changed += _watcherFileHandler;
            _watcher.Created += _watcherFileHandler;
            _watcher.Renamed += _watcherRenamedHandler;
        }
        catch { }
    }

    private void HandleExternalConfigChange(string path)
    {
        if (System.Threading.Volatile.Read(ref _disposed) != 0) return;

        try
        {
            var now = DateTime.UtcNow;
            // debounce before touching the file - the watcher raises a burst
            // of events (LastWrite/Size/FileName) per single save
            if ((now - _lastExternalReloadUtc) < TimeSpan.FromMilliseconds(200))
                return;
            var json = File.ReadAllText(path);
            lock (_jsonLock)
            {
                // identical content means this event either replays our own
                // write or is a duplicate of an already-handled change -
                // the serialized check makes it safe under concurrent events
                if (string.Equals(json, _lastJson, StringComparison.Ordinal))
                    return;
                now = DateTime.UtcNow;
                if ((now - _lastExternalReloadUtc) < TimeSpan.FromMilliseconds(200))
                    return;
                _lastExternalReloadUtc = now;
                var cfgFile = JsonSerializer.Deserialize<ShrinkUConfig>(json);
                if (cfgFile == null) return;
                var prevTags = _current.ExcludedModTags ?? new List<string>();
                var prevMods = _current.ExcludedMods ?? new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                _current = cfgFile;
                _lastJson = json;
                var newTags = _current.ExcludedModTags ?? new List<string>();
                var newMods = _current.ExcludedMods ?? new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                bool tagsChanged = !prevTags.SequenceEqual(newTags, StringComparer.OrdinalIgnoreCase);
                bool modsChanged = !prevMods.SetEquals(newMods);
                if (modsChanged) { try { OnExcludedModsUpdated?.Invoke(); } catch { } }
                if (tagsChanged) { try { OnExcludedTagsUpdated?.Invoke(); } catch { } }
                _logger.LogDebug("ShrinkU configuration reloaded due to external change");
            }
        }
        catch { }
    }

    private static string NormalizeTag(string tag)
    {
        return (tag ?? string.Empty).Trim();
    }
}
