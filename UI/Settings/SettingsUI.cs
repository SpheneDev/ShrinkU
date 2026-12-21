using Dalamud.Bindings.ImGui;
using Dalamud.Interface;
using Dalamud.Interface.Windowing;
using Microsoft.Extensions.Logging;
using ShrinkU.Configuration;
using ShrinkU.Services;
using System.Numerics;
using System;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Collections.Generic;
using System.Windows.Forms;

namespace ShrinkU.UI;

public sealed class SettingsUI : Window
{
    private readonly ILogger _logger;
    private readonly ShrinkUConfigService _configService;
    private readonly TextureConversionService _conversionService;
    private readonly TextureBackupService _backupService;
    private readonly ModStateService _modStateService;
    private readonly Action? _openReleaseNotes;
    private readonly DebugTraceService _debugTrace;
    private readonly Action? _openDebugUi;

    // Tag filtering input state (persisted via config on Apply)
    private volatile bool _orphanScanInFlight = false;
    private DateTime _lastOrphanScanUtc = DateTime.MinValue;
    private System.Threading.CancellationTokenSource? _orphanScanCts;

    public SettingsUI(ILogger logger, ShrinkUConfigService configService, TextureConversionService conversionService, TextureBackupService backupService, ModStateService modStateService, Action? openReleaseNotes = null, DebugTraceService? debugTrace = null, Action? openDebugUi = null)
    : base("ShrinkU Settings###ShrinkUSettingsUI")
    {
        _logger = logger;
        _configService = configService;
        _conversionService = conversionService;
        _backupService = backupService;
        _modStateService = modStateService;
        _openReleaseNotes = openReleaseNotes;
        _debugTrace = debugTrace ?? throw new ArgumentNullException(nameof(debugTrace));
        _openDebugUi = openDebugUi;

        SizeConstraints = new WindowSizeConstraints
        {
            MinimumSize = new Vector2(520, 300),
            MaximumSize = new Vector2(1920, 1080),
        };

        try
        {
            _penumbraModsChangedHandler = () =>
            {
                if (_orphanScanInFlight)
                    return;
                _orphanScanInFlight = true;
                try { _orphanScanCts?.Cancel(); } catch { }
                try { _orphanScanCts?.Dispose(); } catch { }
                _orphanScanCts = new System.Threading.CancellationTokenSource();
                var token = _orphanScanCts.Token;
                System.Threading.Tasks.Task.Run(async () =>
                {
                    try
                    {
                        var orphans = await _backupService.FindOrphanedBackupsAsync(token).ConfigureAwait(false);
                        if (token.IsCancellationRequested) return;
                        _orphaned = orphans ?? new List<TextureBackupService.OrphanBackupInfo>();
                        _lastOrphanScanUtc = DateTime.UtcNow;
                    }
                    catch (System.OperationCanceledException) { }
                    catch { }
                    finally
                    {
                        _orphanScanInFlight = false;
                    }
                }, token);
            };
            _conversionService.OnPenumbraModsChanged += _penumbraModsChangedHandler;
        }
        catch (Exception ex) { _logger.LogError(ex, "Subscribe OnPenumbraModsChanged failed"); }
    }

    

    public override void Draw()
    {
        UiHeader.DrawAccentHeaderBar();

        if (ImGui.BeginTabBar("SettingsTabs"))
        {
            if (ImGui.BeginTabItem("General"))
            {
                ImGui.SetWindowFontScale(1.15f);
                ImGui.TextColored(ShrinkUColors.Accent, "Texture Settings");
                ImGui.Dummy(new Vector2(0, 6f));
                ImGui.SetWindowFontScale(1.0f);

                // Open Release Notes button
                if (ImGui.Button("Open Release Notes"))
                {
                    try { _openReleaseNotes?.Invoke(); }
                    catch (Exception ex) { _logger.LogError(ex, "OpenReleaseNotes failed"); }
                }
                UiTooltip.Show("Open recent changes and highlights for ShrinkU.");
                ImGui.Spacing();
                ImGui.TextColored(ShrinkUColors.Accent, "Processing");
                ImGui.Spacing();
                var mode = _configService.Current.TextureProcessingMode;
                var controller = _configService.Current.AutomaticControllerName ?? string.Empty;
                var spheneIntegrated = !string.IsNullOrWhiteSpace(controller) || _configService.Current.AutomaticHandledBySphene;
                var modeDisplay = mode == TextureProcessingMode.Automatic && spheneIntegrated ? "Automatic (handled by Sphene)" : mode.ToString();
                if (ImGui.BeginCombo("Mode", modeDisplay))
                {
                    if (ImGui.Selectable("Manual", mode == TextureProcessingMode.Manual))
                    {
                        _configService.Current.TextureProcessingMode = TextureProcessingMode.Manual;
                        _configService.Save();
                        try { _conversionService.OnProcessingModeChanged(TextureProcessingMode.Manual); } catch { }
                    }
                    if (spheneIntegrated)
                    {
                        var isAuto = mode == TextureProcessingMode.Automatic;
                        if (ImGui.Selectable("Automatic (handled by Sphene)", isAuto))
                        {
                            _configService.Current.TextureProcessingMode = TextureProcessingMode.Automatic;
                            _configService.Current.AutomaticHandledBySphene = true;
                            _configService.Current.AutomaticControllerName = string.IsNullOrWhiteSpace(controller) ? "Sphene" : controller;
                            _configService.Save();
                            try { _conversionService.OnProcessingModeChanged(TextureProcessingMode.Automatic); } catch { }
                        }
                    }
                    else
                    {
                        if (ImGui.Selectable("Automatic", mode == TextureProcessingMode.Automatic))
                        {
                            _configService.Current.TextureProcessingMode = TextureProcessingMode.Automatic;
                            _configService.Current.AutomaticHandledBySphene = false;
                            _configService.Current.AutomaticControllerName = string.Empty;
                            _configService.Save();
                            try { _conversionService.OnProcessingModeChanged(TextureProcessingMode.Automatic); } catch { }
                        }
                    }
                    ImGui.EndCombo();
                }
                UiTooltip.Show("Select how ShrinkU processes textures. When integrated with Sphene, only the Sphene-handled automatic mode is available.");

                ImGui.Separator();
                ImGui.TextColored(ShrinkUColors.Accent, "Backups");
                ImGui.Spacing();
                var fullModBackup = _configService.Current.EnableFullModBackupBeforeConversion;
                if (ImGui.Checkbox("Create full mod PMP backup before conversion", ref fullModBackup))
                {
                    _configService.Current.EnableFullModBackupBeforeConversion = fullModBackup;
                    _configService.Current.EnableBackupBeforeConversion = false;
                    _configService.Current.EnableZipCompressionForBackups = false;
                    _configService.Current.DeleteOriginalBackupsAfterCompression = false;
                    _configService.Save();
                }

                ImGui.Separator();
                ImGui.TextColored(ShrinkUColors.Accent, "Restore");
                ImGui.Spacing();
                bool autoRestore = _configService.Current.AutoRestoreInefficientMods;
                if (ImGui.Checkbox("Auto-restore backups for inefficient mods", ref autoRestore))
                {
                    _configService.Current.AutoRestoreInefficientMods = autoRestore;
                    _configService.Save();
                }
                UiTooltip.Show("Automatically restore the latest backup when a mod becomes larger after conversion.");

                ImGui.Separator();
                ImGui.TextColored(ShrinkUColors.Accent, "Penumbra Integration");
                ImGui.Spacing();
                bool showPenumbraButton = _configService.Current.ShowPenumbraButton;
                if (ImGui.Checkbox("Show ShrinkU button in Penumbra mod list", ref showPenumbraButton))
                {
                    _configService.Current.ShowPenumbraButton = showPenumbraButton;
                    _configService.Save();
                }
                UiTooltip.Show("When enabled, a small ShrinkU button appears next to each mod in Penumbra's mod list.");

                ImGui.Separator();
                ImGui.TextColored(ShrinkUColors.Accent, "Overview");
                ImGui.Spacing();
                bool showFiles = _configService.Current.ShowModFilesInOverview;
                if (ImGui.Checkbox("Show file rows in overview", ref showFiles))
                {
                    _configService.Current.ShowModFilesInOverview = showFiles;
                    _configService.Save();
                }
                UiTooltip.Show("Display individual files under each mod in the overview table.");
                

                ImGui.Separator();
                ImGui.TextColored(ShrinkUColors.Accent, "Storage");
                ImGui.Spacing();
                ImGui.Text("Backup Folder:");
                ImGui.SameLine();
                ImGui.TextWrapped(_configService.Current.BackupFolderPath);
                ImGui.PushStyleColor(ImGuiCol.Button, ShrinkUColors.Accent);
                ImGui.PushStyleColor(ImGuiCol.ButtonHovered, ShrinkUColors.AccentHovered);
                ImGui.PushStyleColor(ImGuiCol.ButtonActive, ShrinkUColors.AccentActive);
                ImGui.PushStyleColor(ImGuiCol.Text, ShrinkUColors.ButtonTextOnAccent);
                var browseClicked = ImGui.Button("Browse...");
                UiTooltip.Show("Choose where ShrinkU stores its backup files.");
                if (browseClicked)
                {
                    OpenFolderPicker();
                }
                ImGui.SameLine();
                var openClicked = ImGui.Button("Open Folder");
                UiTooltip.Show("Open the current backup folder in Explorer.");
                if (openClicked)
                {
                    try
                    {
                        var path = _configService.Current.BackupFolderPath;
                        if (!string.IsNullOrWhiteSpace(path))
                        {
                            try { Directory.CreateDirectory(path); }
                            catch (Exception ex) { _logger.LogError(ex, "CreateDirectory failed for {path}", path); }
                            try
                            {
                                Process.Start(new ProcessStartInfo("explorer.exe", path) { UseShellExecute = true });
                            }
                            catch (Exception ex) { _logger.LogError(ex, "Open backup folder failed for {path}", path); }
                        }
                    }
                    catch (Exception ex) { _logger.LogError(ex, "Open backup folder outer failed"); }
                }
                ImGui.PopStyleColor(4);

                var backupDir = _configService.Current.BackupFolderPath;
                if (!string.Equals(backupDir ?? string.Empty, _backupSummaryPath, StringComparison.Ordinal))
                {
                    _backupSummaryPath = backupDir ?? string.Empty;
                    _backupSummaryLastScanUtc = DateTime.MinValue;
                }
                EnsureBackupSummary();
                ImGui.Spacing();
                ImGui.TextColored(ShrinkUColors.Accent, "Backup Summary");
                ImGui.Text($"ZIP Backups: {_backupZipCount} ({FormatSize(_backupZipBytes)})");
                ImGui.Text($"PMP Backups: {_backupPmpCount} ({FormatSize(_backupPmpBytes)})");
                ImGui.Spacing();

            ImGui.EndTabItem();
        }

            if (ImGui.BeginTabItem("Debug"))
            {
                ImGui.SetWindowFontScale(1.15f);
                ImGui.TextColored(ShrinkUColors.Accent, "Debug");
                ImGui.Dummy(new Vector2(0, 6f));
                ImGui.SetWindowFontScale(1.0f);

                bool modState = _configService.Current.DebugTraceModStateChanges;
                if (ImGui.Checkbox("Trace mod_state.json saves", ref modState))
                {
                    _configService.Current.DebugTraceModStateChanges = modState;
                    _configService.Save();
                }
                bool uiRefresh = _configService.Current.DebugTraceUiRefresh;
                if (ImGui.Checkbox("Trace UI refresh triggers", ref uiRefresh))
                {
                    _configService.Current.DebugTraceUiRefresh = uiRefresh;
                    _configService.Save();
                }

                bool actions = _configService.Current.DebugTraceActions;
                if (ImGui.Checkbox("Trace actions/events", ref actions))
                {
                    _configService.Current.DebugTraceActions = actions;
                    _configService.Save();
                }

                ImGui.Spacing();
                if (ImGui.Button("Open Debug UI"))
                {
                    try { _openDebugUi?.Invoke(); }
                    catch (Exception ex) { _logger.LogError(ex, "OpenDebugUi failed"); }
                }
                ImGui.SameLine();
                if (ImGui.Button("Clear Traces"))
                {
                    try { _debugTrace.Clear(); }
                    catch (Exception ex) { _logger.LogError(ex, "DebugTrace.Clear failed"); }
                }

                ImGui.EndTabItem();
            }

            ImGui.EndTabBar();
        }
    }

    private void OpenFolderPicker()
    {
        try
        {
            using var dialog = new FolderBrowserDialog();
            dialog.Description = "Select backup folder for ShrinkU";
            dialog.SelectedPath = _configService.Current.BackupFolderPath;
            dialog.ShowNewFolderButton = true;

            if (dialog.ShowDialog() == DialogResult.OK && !string.IsNullOrWhiteSpace(dialog.SelectedPath))
            {
                _configService.Current.BackupFolderPath = dialog.SelectedPath;
                _configService.Save();
                _logger.LogDebug("Backup folder changed to: {path}", dialog.SelectedPath);
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to open folder picker");
        }
    }

    private List<TextureBackupService.OrphanBackupInfo> _orphaned = new List<TextureBackupService.OrphanBackupInfo>();
    private string _backupSummaryPath = string.Empty;
    private DateTime _backupSummaryLastScanUtc = DateTime.MinValue;
    private volatile bool _backupSummaryScanInFlight = false;
    private System.Threading.CancellationTokenSource? _backupSummaryScanCts;
    private int _backupZipCount = 0;
    private long _backupZipBytes = 0;
    private int _backupPmpCount = 0;
    private long _backupPmpBytes = 0;

    private string FormatSize(long bytes)
    {
        if (bytes < 0) return "-";
        string[] units = { "B", "KB", "MB", "GB", "TB" };
        double size = bytes;
        int unit = 0;
        while (size >= 1024 && unit < units.Length - 1)
        {
            size /= 1024;
            unit++;
        }
        return unit == 0 ? $"{bytes} {units[unit]}" : $"{size:0.##} {units[unit]}";
    }

    private void EnsureBackupSummary()
    {
        try
        {
            if (_backupSummaryScanInFlight)
                return;
            var path = _backupSummaryPath;
            if (string.IsNullOrWhiteSpace(path) || !Directory.Exists(path))
                return;
            var now = DateTime.UtcNow;
            if ((now - _backupSummaryLastScanUtc).TotalSeconds < 10)
                return;
            _backupSummaryScanInFlight = true;
            try { _backupSummaryScanCts?.Cancel(); } catch { }
            try { _backupSummaryScanCts?.Dispose(); } catch { }
            _backupSummaryScanCts = new System.Threading.CancellationTokenSource();
            var token = _backupSummaryScanCts.Token;
            System.Threading.Tasks.Task.Run(() =>
            {
                int zipCount = 0;
                long zipBytes = 0;
                int pmpCount = 0;
                long pmpBytes = 0;
                int skippedOther = 0;
                var skippedSamples = new List<string>();
                var topDirs = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
                try
                {
                    foreach (var file in Directory.EnumerateFiles(path, "*", SearchOption.AllDirectories))
                    {
                        if (token.IsCancellationRequested) break;
                        var name = Path.GetFileName(file) ?? string.Empty;
                        long len = 0;
                        try { len = new FileInfo(file).Length; }
                        catch { len = 0; }
                        // Current backups are content-addressed (<sha1>.pmp / hash zips) - the
                        // legacy mod_backup_* / backup_* prefixes only exist on pre-migration
                        // leftovers. Counting by extension matches reality for both schemes.
                        var isPmp = name.EndsWith(".pmp", StringComparison.OrdinalIgnoreCase);
                        var isZip = name.EndsWith(".zip", StringComparison.OrdinalIgnoreCase);
                        if (isPmp)
                        {
                            pmpCount++;
                            pmpBytes += len;
                        }
                        else if (isZip)
                        {
                            zipCount++;
                            zipBytes += len;
                        }
                        else
                        {
                            skippedOther++;
                            if (skippedSamples.Count < 8)
                                skippedSamples.Add(Path.GetRelativePath(path, file));
                        }
                        try
                        {
                            var rel = Path.GetRelativePath(path, file);
                            var top = rel.Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar)[0];
                            topDirs.TryGetValue(top, out var c);
                            topDirs[top] = c + 1;
                        }
                        catch { }
                    }
                }
                catch { }
                try
                {
                    var topSummary = string.Join(", ", topDirs.OrderByDescending(kv => kv.Value).Take(6).Select(kv => kv.Key + "=" + kv.Value));
                    _logger.LogDebug("BackupSummary diag: root={root} zip={zipCount}/{zipBytes} pmp={pmpCount}/{pmpBytes} skippedOther={skipped} topDirs=[{top}] skippedSamples=[{samples}]",
                        path, zipCount, zipBytes, pmpCount, pmpBytes, skippedOther, topSummary, string.Join(" | ", skippedSamples));
                }
                catch { }
                _backupZipCount = zipCount;
                _backupZipBytes = zipBytes;
                _backupPmpCount = pmpCount;
                _backupPmpBytes = pmpBytes;
                _backupSummaryLastScanUtc = DateTime.UtcNow;
                _backupSummaryScanInFlight = false;
            }, token);
        }
        catch (Exception ex) { _logger.LogError(ex, "EnsureBackupSummary scheduling failed"); }
    }

    private Action? _penumbraModsChangedHandler;
    public void Dispose()
    {
        try { if (_penumbraModsChangedHandler != null) _conversionService.OnPenumbraModsChanged -= _penumbraModsChangedHandler; } catch { }
        try { _orphanScanCts?.Cancel(); } catch { }
        try { _orphanScanCts?.Dispose(); } catch { }
        _orphanScanCts = null;
        try { _backupSummaryScanCts?.Cancel(); } catch { }
        try { _backupSummaryScanCts?.Dispose(); } catch { }
        _backupSummaryScanCts = null;
    }
}
