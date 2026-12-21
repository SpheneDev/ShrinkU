namespace ShrinkU.Helpers;

/// <summary>
/// Dependency-free eligibility logic for backup restoration. Conversion state is intentionally
/// not part of the decision: a manually created full mod backup is a valid restore point even
/// when the installed mod was never converted.
/// </summary>
public static class RestoreActionPolicy
{
    /// <summary>
    /// Returns true when an installed mod has at least one restorable backup artifact.
    /// Orphaned entries are excluded because their primary recovery action is install, not restore.
    /// </summary>
    public static bool CanRestoreBackup(bool hasTextureBackup, bool hasPmpBackup, bool isOrphan)
    {
        return (hasTextureBackup || hasPmpBackup) && !isOrphan;
    }
}
