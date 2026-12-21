using System;
using System.Collections.Generic;
using System.IO;

namespace ShrinkU.Helpers;

/// <summary>
/// IO-level UI texture classification shared by the texture scan and the conversion funnel.
/// Always active (owner decision): files redirected to ui/ game paths never enter ShrinkU's
/// texture lists, conversion candidates or inventory numbers. Backups are unaffected on purpose -
/// a full mod backup must keep every file, including UI textures, so restores stay complete.
/// </summary>
public static class UiTextureFilter
{
    /// <summary>Collects the complete local-path to game-path redirection map of a mod
    /// (meta.json plus legacy files) - diagnostics only.</summary>
    public static Dictionary<string, string> GetAllRedirections(string modAbsDir)
    {
        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (string.IsNullOrWhiteSpace(modAbsDir) || !Directory.Exists(modAbsDir))
            return result;
        TryParseAllInto(Path.Combine(modAbsDir, "meta.json"), result);
        TryParseAllInto(Path.Combine(modAbsDir, "default_mod.json"), result);
        IEnumerable<string> groupFiles;
        try { groupFiles = Directory.EnumerateFiles(modAbsDir, "group_*.json", SearchOption.TopDirectoryOnly); }
        catch { return result; }
        foreach (var groupFile in groupFiles)
            TryParseAllInto(groupFile, result);
        return result;
    }

    private static void TryParseAllInto(string jsonPath, Dictionary<string, string> result)
    {
        try
        {
            if (!File.Exists(jsonPath))
                return;
            var text = File.ReadAllText(jsonPath);
            foreach (var kvp in UiTextureFilterMath.ParseRedirections(text))
                result[kvp.Key] = kvp.Value;
        }
        catch
        {
        }
    }

    /// <summary>
    /// Answers whether one absolute file inside a mod directory is excluded from ShrinkU entirely:
    /// interface-redirected files (ui/ or common/font/ game paths), ui/-shaped disk paths and
    /// orphan files without any redirection - see UiTextureFilterMath.ShouldExcludeFile.
    /// The redirections map must come from GetAllRedirections for the same mod.
    /// </summary>
    public static bool IsExcludedTextureFile(string modAbsDir, string absoluteFile, IReadOnlyDictionary<string, string> redirections)
    {
        var relative = UiTextureFilterMath.NormalizeLocalPath(Path.GetRelativePath(modAbsDir, absoluteFile));
        return UiTextureFilterMath.ShouldExcludeFile(relative, redirections);
    }
}
