using System;
using System.Collections.Generic;
using System.Text.Json;

namespace ShrinkU.Helpers;

/// <summary>
/// Dependency-free parsing and classification for UI texture filtering. Penumbra mods carry
/// their redirections as JSON (default_mod.json plus group_*.json): objects named "Files" or
/// "FileSwaps" map game paths to mod-local file paths. Any local file whose game path lives in
/// the ui/ namespace is a UI texture that must never be compressed or counted by ShrinkU.
/// Pure functions - no logging, no Dalamud references - so unit tests can link this file directly.
/// </summary>
public static class UiTextureFilterMath
{
    /// <summary>Game paths that identify interface textures which must never be compressed:
    /// the ui/ namespace (ui/uld, ui/icon, ui/map, ...) plus common/font/ - font glyph and
    /// controller button icon textures are rendered by the interface just the same.</summary>
    public static bool IsUiGamePath(string? gamePath)
    {
        if (string.IsNullOrWhiteSpace(gamePath))
            return false;
        var normalized = gamePath.Replace('\\', '/').TrimStart('/');
        return normalized.StartsWith("ui/", StringComparison.OrdinalIgnoreCase)
            || normalized.StartsWith("common/font/", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Central per-file exclusion decision (owner rules, always active). A texture file is
    /// excluded from every ShrinkU list, counter and conversion path when any of these holds:
    /// 1. its redirection targets an interface game path (ui/ or common/font/),
    /// 2. its mod-relative disk path exposes the ui/ shape directly (structure-mirroring mods),
    /// 3. it has NO redirection at all while the mod's map parsed non-empty - such orphan files
    ///    are never loaded by Penumbra under any option configuration: zero VRAM, zero benefit.
    /// A completely empty redirection map means the parse found nothing (corrupt or exotic mod)
    /// and disables the orphan rule conservatively - such mods keep their pre-filter behavior.
    /// </summary>
    public static bool ShouldExcludeFile(string? modRelativePath, IReadOnlyDictionary<string, string> redirections)
    {
        var rel = NormalizeLocalPath(modRelativePath);
        if (rel.Length == 0)
            return false;
        if (IsUiPathByShape(rel))
            return true;
        if (redirections.TryGetValue(rel, out var gamePath))
            return IsUiGamePath(gamePath);
        return redirections.Count > 0;
    }

    /// <summary>Normalizes a mod-local relative path for comparison: forward slashes, no leading separators.</summary>
    public static string NormalizeLocalPath(string? path)
    {
        if (string.IsNullOrWhiteSpace(path))
            return string.Empty;
        return path.Replace('\\', '/').Trim().TrimStart('/');
    }

    /// <summary>Fallback heuristic for files without any JSON redirection: mods that mirror the game
    /// folder structure on disk expose the ui/ namespace directly in the local path.</summary>
    public static bool IsUiPathByShape(string? modRelativePath)
    {
        var normalized = NormalizeLocalPath(modRelativePath);
        return normalized.StartsWith("ui/", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Parses one redirection JSON document (default_mod.json or any group_*.json) and collects every
    /// mod-local path that is redirected to a ui/ game path. The walk is recursive over the whole
    /// document: any object property named "Files" or "FileSwaps" with string-to-string entries is
    /// treated as a redirection table, regardless of group format variations.
    /// </summary>
    public static HashSet<string> ParseUiTargetedLocalPaths(string jsonText)
    {
        var result = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var kvp in ParseRedirections(jsonText))
        {
            if (IsUiGamePath(kvp.Value))
                result.Add(kvp.Key);
        }
        return result;
    }

    /// <summary>
    /// Parses one redirection JSON document into the complete local-path to game-path map.
    /// Same recursive walk as the ui projection - diagnostics use this to explain classifications.
    /// </summary>
    public static Dictionary<string, string> ParseRedirections(string jsonText)
    {
        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (string.IsNullOrWhiteSpace(jsonText))
            return result;
        try
        {
            using var doc = JsonDocument.Parse(jsonText);
            CollectRedirections(doc.RootElement, result);
        }
        catch
        {
        }
        return result;
    }

    private static void CollectRedirections(JsonElement element, Dictionary<string, string> result)
    {
        switch (element.ValueKind)
        {
            case JsonValueKind.Object:
                foreach (var property in element.EnumerateObject())
                {
                    if ((string.Equals(property.Name, "Files", StringComparison.OrdinalIgnoreCase)
                        || string.Equals(property.Name, "FileSwaps", StringComparison.OrdinalIgnoreCase))
                        && property.Value.ValueKind == JsonValueKind.Object)
                    {
                        CollectRedirectionTable(property.Value, result);
                    }
                    else
                    {
                        CollectRedirections(property.Value, result);
                    }
                }
                break;
            case JsonValueKind.Array:
                foreach (var item in element.EnumerateArray())
                    CollectRedirections(item, result);
                break;
        }
    }

    private static void CollectRedirectionTable(JsonElement table, Dictionary<string, string> result)
    {
        foreach (var entry in table.EnumerateObject())
        {
            // Key is the game path, value is the mod-local file path.
            if (entry.Value.ValueKind != JsonValueKind.String)
                continue;
            var localPath = NormalizeLocalPath(entry.Value.GetString());
            if (localPath.Length > 0)
                result[localPath] = entry.Name;
        }
    }
}
