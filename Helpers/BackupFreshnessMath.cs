using System;
using System.Collections.Generic;

namespace ShrinkU.Helpers;

/// <summary>
/// Dependency-free decision logic for backup freshness: a backup is current when every
/// original-content texture (uncompressed or legacy compressed - never a conversion output)
/// present on disk is already secured in the backup with a matching size.
/// Pure functions - no IO - so unit tests can link this file directly.
/// </summary>
public static class BackupFreshnessMath
{
    public readonly record struct TextureFileState(string RelativePath, long SizeBytes, TextureFormatMath.CompressionClass Class);

    /// <summary>
    /// Returns true when the backup secures every original-content texture in <paramref name="currentFiles"/>.
    /// Files classified as OptimalCompressed or Unknown never require securing: BC7+ files either are
    /// conversion outputs (whose originals a refresh would destroy) or never needed conversion.
    /// </summary>
    public static bool IsBackupCurrent(IReadOnlyDictionary<string, long> backupEntries, IReadOnlyList<TextureFileState> currentFiles)
    {
        foreach (var file in currentFiles)
        {
            if (file.Class != TextureFormatMath.CompressionClass.Uncompressed
                && file.Class != TextureFormatMath.CompressionClass.LegacyCompressed)
                continue;
            if (!backupEntries.TryGetValue(file.RelativePath, out var backupSize) || backupSize != file.SizeBytes)
                return false;
        }
        return true;
    }
}
