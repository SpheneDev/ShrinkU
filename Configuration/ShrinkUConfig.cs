using Dalamud.Configuration;
using System;
using System.IO;
using System.Collections.Generic;

namespace ShrinkU.Configuration;

public enum TextureProcessingMode
{
    Manual = 0,
    Automatic = 1,
}

public sealed class ShrinkUConfig : IPluginConfiguration
{
    public int Version { get; set; } = 1;
    // Texture processing settings
    public TextureProcessingMode TextureProcessingMode { get; set; } = TextureProcessingMode.Manual;
    public bool AutomaticHandledBySphene { get; set; } = false;
    public string AutomaticControllerName { get; set; } = string.Empty;
    public bool EnableBackupBeforeConversion { get; set; } = false;
    public bool EnableFullModBackupBeforeConversion { get; set; } = true;
    public bool EnableZipCompressionForBackups { get; set; } = true;
    public bool DeleteOriginalBackupsAfterCompression { get; set; } = true;
    public bool StrictPerModRestore { get; set; } = true;
    public bool DeleteOldBackupsOnVersionChange { get; set; } = false;
    // Conversion filters
    public List<string> KnownModTags { get; set; } = new List<string>();
    public HashSet<string> ExcludedMods { get; set; } = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
    
    // Backup folder configuration
    public string BackupFolderPath { get; set; } = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.MyDocuments), "ShrinkU", "Backups");

    // UI layout persistence
    public float LeftPanelWidthPx { get; set; } = 0f;
    public float ScannedFilesFirstColWidth { get; set; } = 30f;
    public float ScannedFilesSizeColWidth { get; set; } = 85f;
    public float ScannedFilesActionColWidth { get; set; } = 91f;

    // Conversion UI settings (persisted)
    public bool FilterPenumbraUsedOnly { get; set; } = false;
    public bool FilterNonConvertibleMods { get; set; } = true;
    public string ScanSortKey { get; set; } = "ModName"; // "FileName" or "ModName"
    public bool ScanSortAsc { get; set; } = true;
    // Control visibility of individual file rows in the overview table
    public bool ShowModFilesInOverview { get; set; } = false;
    // When converting via ShrinkU UI, include hidden mod textures even if filtered out
    public bool IncludeHiddenModTexturesOnConvert { get; set; } = true;

    // Inefficient mods handling
    public List<string> InefficientMods { get; set; } = new List<string>();
    public bool HideInefficientMods { get; set; } = false;
    public bool AutoRestoreInefficientMods { get; set; } = true;

    public Dictionary<string, ExternalChangeMarker> ExternalConvertedMods { get; set; } = new(StringComparer.OrdinalIgnoreCase);

    // One-time startup cleanup: mods whose inventory-proven lack of conversion benefit
    // made their persisted size measurements meaningless (or mislabeled, for BC7-on-disk
    // mods without backup) had those measurements cleared once. Guard flag so the
    // cleanup never runs twice.
    public bool NoBenefitSizeDataCleanupDone { get; set; } = false;

    // Penumbra integration
    public bool ShowPenumbraButton { get; set; } = true;

    // First-run setup gating
    public bool FirstRunCompleted { get; set; } = false;

    // Persisted ConversionUI view state so dev builds can restore the window as it was before a reload.
    public bool ConversionUiWasOpen { get; set; } = false;
    public bool ConversionUiPotentialView { get; set; } = false;
    public string ConversionUiScanFilter { get; set; } = string.Empty;

    // Release changelog tracking
    public string LastSeenReleaseChangelogVersion { get; set; } = string.Empty;
    public string ReleaseChangelogUrl { get; set; } = "https://raw.githubusercontent.com/SpheneDev/repo/refs/heads/main/changelogs/shrinku.json";

    // Debug tracing controls
    public bool DebugTraceModStateChanges { get; set; } = false;
    public bool DebugTraceUiRefresh { get; set; } = false;
    public bool DebugTraceActions { get; set; } = false;

    public int MaxStartupThreads { get; set; } = Math.Max(1, Math.Min(Environment.ProcessorCount, 4));
    public int StartupMaxDurationSeconds { get; set; } = 30;
    public int StartupFolderTimeoutSeconds { get; set; } = 10;
    public int StartupCpuLimitPercent { get; set; } = 80;
    public bool EnableStartupPriorityQueue { get; set; } = true;
}

public sealed class ExternalChangeMarker
{
    public string Reason { get; set; } = string.Empty;
    public DateTime AtUtc { get; set; } = DateTime.MinValue;
}
