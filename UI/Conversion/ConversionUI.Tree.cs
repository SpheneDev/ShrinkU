using System;
using System.Collections.Generic;
using System.Linq;
using System.IO;
using Microsoft.Extensions.Logging;

namespace ShrinkU.UI;

public sealed partial class ConversionUI
{
    private sealed class TableCatNode
    {
        public string Name { get; }
        public Dictionary<string, TableCatNode> Children { get; } = new(StringComparer.OrdinalIgnoreCase);
        public List<string> Mods { get; } = new();
        public TableCatNode(string name) => Name = name;
    }

    private enum FlatRowKind { Folder, Mod, File }
    private sealed class FlatRow
    {
        public FlatRowKind Kind;
        public TableCatNode Node = null!;
        public string FolderPath = string.Empty;
        public string Mod = string.Empty;
        public string File = string.Empty;
        public int Depth;
    }

    private TableCatNode BuildTableCategoryTree(IEnumerable<string> mods)
    {
        var root = new TableCatNode("/");
        foreach (var mod in mods)
        {
            if (string.IsNullOrWhiteSpace(mod))
                continue;
            var isOrphan = _orphaned.Any(x => string.Equals(x.ModFolderName, mod, StringComparison.OrdinalIgnoreCase));
            if (isOrphan)
            {
                if (!root.Children.TryGetValue("Uninstalled", out var uninst))
                    root.Children["Uninstalled"] = uninst = new TableCatNode("Uninstalled");
                uninst.Mods.Add(mod);
                continue;
            }

            if (!_modPaths.TryGetValue(mod, out var fullPath) || string.IsNullOrWhiteSpace(fullPath))
            {
                if (!root.Children.TryGetValue("(Uncategorized)", out var unc))
                    root.Children["(Uncategorized)"] = unc = new TableCatNode("(Uncategorized)");
                unc.Mods.Add(mod);
                continue;
            }

            string folderOnly;
            try
            {
                int lastSlash = fullPath.LastIndexOf('/');
                folderOnly = lastSlash >= 0 ? fullPath.Substring(0, lastSlash) : string.Empty;
            }
            catch
            {
                folderOnly = string.Empty;
            }

            var parts = folderOnly.Split('/', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            if (parts.Length == 0)
            {
                if (!root.Children.TryGetValue("(Uncategorized)", out var unc2))
                    root.Children["(Uncategorized)"] = unc2 = new TableCatNode("(Uncategorized)");
                unc2.Mods.Add(mod);
                continue;
            }

            var cursor = root;
            for (var i = 0; i < parts.Length; i++)
            {
                var seg = parts[i];
                if (!cursor.Children.TryGetValue(seg, out var next))
                {
                    next = new TableCatNode(seg);
                    cursor.Children[seg] = next;
                }
                cursor = next;
            }
            cursor.Mods.Add(mod);
        }
        return root;
    }

    private IEnumerable<KeyValuePair<string, TableCatNode>> OrderedChildrenPairs(TableCatNode node)
    {
        return node.Children
            .OrderBy(kv => kv.Key.Equals("Uninstalled", StringComparison.OrdinalIgnoreCase) ? -1
                             : kv.Key.Equals("(Uncategorized)", StringComparison.OrdinalIgnoreCase) ? 1 : 0)
            .ThenBy(kv => kv.Key, StringComparer.OrdinalIgnoreCase);
    }

    private void CollectFolderPaths(TableCatNode node, string prefix, List<string> output)
    {
        foreach (var (name, child) in OrderedChildrenPairs(node))
        {
            var full = string.IsNullOrEmpty(prefix) ? name : $"{prefix}/{name}";
            output.Add(full);
            CollectFolderPaths(child, full, output);
        }
    }

    private bool HasSelectableFiles(TableCatNode node, Dictionary<string, List<string>> visibleByMod)
    {
        foreach (var mod in node.Mods)
        {
            if (visibleByMod.TryGetValue(mod, out var files) && files != null && files.Count > 0)
                return true;
        }
        foreach (var child in node.Children.Values)
        {
            if (HasSelectableFiles(child, visibleByMod))
                return true;
        }
        return false;
    }

    private void BuildFlatRows(TableCatNode node, Dictionary<string, List<string>> visibleByMod, string pathPrefix, int depth)
    {
        foreach (var (name, child) in OrderedChildrenPairs(node))
        {
            var fullPath = string.IsNullOrEmpty(pathPrefix) ? name : $"{pathPrefix}/{name}";
            _flatRows.Add(new FlatRow { Kind = FlatRowKind.Folder, Node = child, FolderPath = fullPath, Depth = depth });
            var catOpen = _filterPenumbraUsedOnly || _expandedFolders.Contains(fullPath);
            if (!catOpen)
                continue;

            BuildFlatRows(child, visibleByMod, fullPath, depth + 1);
        }
        foreach (var mod in node.Mods)
        {
            if (string.IsNullOrWhiteSpace(mod))
                continue;
            if (!visibleByMod.ContainsKey(mod))
                continue;
            _flatRows.Add(new FlatRow { Kind = FlatRowKind.Mod, Node = node, Mod = mod, Depth = depth });
            if (_configService.Current.ShowModFilesInOverview && _expandedMods.Contains(mod))
            {
                List<string>? files = null;
                if (_scannedByMod.TryGetValue(mod, out var all) && all != null && all.Count > 0)
                    files = all;
                else if (visibleByMod.TryGetValue(mod, out var vis) && vis != null)
                    files = vis;
                if (files != null)
                {
                    for (int i = 0; i < files.Count; i++)
                        _flatRows.Add(new FlatRow { Kind = FlatRowKind.File, Node = node, Mod = mod, File = files[i], Depth = depth + 1 });
                }
            }
        }
    }

    private void BuildFolderCountsCache(TableCatNode node, Dictionary<string, List<string>> visibleByMod, string pathPrefix)
    {
        foreach (var (name, child) in OrderedChildrenPairs(node))
        {
            var fullPath = string.IsNullOrEmpty(pathPrefix) ? name : $"{pathPrefix}/{name}";
            int modsTotal = 0, modsConverted = 0, texturesTotal = 0, texturesConverted = 0, modsBackedUp = 0;
            long origBytes = 0, compBytes = 0;
            var stack = new Stack<TableCatNode>();
            stack.Push(child);
            while (stack.Count > 0)
            {
                var cur = stack.Pop();
                modsTotal += cur.Mods.Count;
                var usedOnlyActive = _filterPenumbraUsedOnly;
                var invSnapCat = _inventoryService?.Snapshot;
                foreach (var m in cur.Mods)
                {
                    _scannedByMod.TryGetValue(m, out var files);
                    // Backup coverage is tracked for the tooltip declaration only - it must
                    // never drive the converted counters (inventory header truth does).
                    if (GetOrQueryModBackup(m) || GetOrQueryModTextureBackup(m) || GetOrQueryModPmp(m))
                        modsBackedUp++;

                    int modTexTotal;
                    int modTexConverted;
                    bool modInvBacked;
                    if (usedOnlyActive)
                    {
                        // Category summaries must match the rows below them: count and size
                        // only the textures actually in use, inventory-backed where possible.
                        GetUsedOnlyCounts(m, files, out var uTotal, out var uConv, out var uInvBacked);
                        modTexTotal = uTotal;
                        modTexConverted = uConv;
                        modInvBacked = uInvBacked;
                        GetUsedOnlyVramSums(m, out var uOrigVram, out var uCurVram, out var uCovered);
                        if (uCovered > 0)
                        {
                            origBytes += uOrigVram;
                            compBytes += uCurVram;
                        }
                    }
                    else
                    {
                        modTexTotal = files != null ? files.Count : 0;
                        // Inventory header truth first - identical to the row brackets below;
                        // backup comparison only as a transient fallback before the first scan.
                        if (invSnapCat != null && invSnapCat.ByMod.TryGetValue(m, out var invCat) && invCat != null && invCat.FileCount > 0)
                        {
                            modInvBacked = true;
                            modTexConverted = Math.Min(invCat.OptimalCompressedFiles, modTexTotal);
                        }
                        else
                        {
                            modInvBacked = false;
                            modTexConverted = 0;
                            if (_cachedPerModSavings.TryGetValue(m, out var s) && s != null && s.ComparedFiles > 0)
                                modTexConverted = s.ComparedFiles;
                            else
                            {
                                var snap = _modStateSnapshot ?? _modStateService.Snapshot();
                                if (snap.TryGetValue(m, out var st) && st != null && st.ComparedFiles > 0)
                                    modTexConverted = st.ComparedFiles;
                            }
                        }
                        texturesTotal += modTexTotal;
                        texturesConverted += modTexConverted;

                        int modTexCount = modTexTotal;
                        if (modTexCount <= 0)
                        {
                            var snap2 = _modStateSnapshot ?? _modStateService.Snapshot();
                            if (snap2.TryGetValue(m, out var st2) && st2 != null)
                                modTexCount = Math.Max(0, st2.TotalTextures);
                        }
                        if (modTexCount > 0)
                        {
                            var modOrig = GetOrQueryModOriginalTotal(m);
                            if (modOrig > 0) origBytes += modOrig;
                        }
                        var hasBackupM = GetOrQueryModBackup(m);
                        if (hasBackupM)
                        {
                            var snap2 = _modStateSnapshot ?? _modStateService.Snapshot();
                            if (modTexCount > 0 && snap2.TryGetValue(m, out var st3) && st3 != null && st3.CurrentBytes > 0 && st3.ComparedFiles > 0 && !st3.InstalledButNotConverted)
                                compBytes += st3.CurrentBytes;
                            else if (_cachedPerModSavings.TryGetValue(m, out var stats) && stats != null && stats.CurrentBytes > 0 && stats.ComparedFiles > 0)
                            {
                                if (modTexCount > 0)
                                    compBytes += stats.CurrentBytes;
                            }
                        }
                    }

                    if (usedOnlyActive)
                    {
                        texturesTotal += modTexTotal;
                        if (modInvBacked)
                            texturesConverted += modTexConverted;
                    }

                    // A mod counts as done when the inventory proves every convertible texture
                    // is BC7 - or when there is nothing convertible at all (vacuously done).
                    if (modInvBacked && modTexTotal > 0)
                    {
                        if (modTexConverted >= modTexTotal)
                            modsConverted++;
                    }
                    else if (modTexTotal == 0)
                    {
                        modsConverted++;
                    }
                }
                foreach (var ch in cur.Children.Values)
                    stack.Push(ch);
            }
            _folderCountsCache[fullPath] = (modsTotal, Math.Min(modsConverted, modsTotal), texturesTotal, Math.Min(texturesConverted, texturesTotal), modsBackedUp);
            _folderSizeCache[fullPath] = (origBytes, compBytes);
            BuildFolderCountsCache(child, visibleByMod, fullPath);
        }
    }

    private int CountModsRecursive(TableCatNode node)
    {
        var count = node.Mods.Count;
        foreach (var child in node.Children.Values)
            count += CountModsRecursive(child);
        return count;
    }

    private int CountConvertedModsRecursive(TableCatNode node)
    {
        var count = 0;
        foreach (var mod in node.Mods)
        {
            var hasBackup = GetOrQueryModBackup(mod);
            if (hasBackup)
                count++;
        }
        foreach (var child in node.Children.Values)
            count += CountConvertedModsRecursive(child);
        return count;
    }

    private int CountTexturesRecursive(TableCatNode node)
    {
        var count = 0;
        foreach (var mod in node.Mods)
        {
            if (_scannedByMod.TryGetValue(mod, out var files) && files != null)
                count += files.Count;
        }
        foreach (var child in node.Children.Values)
            count += CountTexturesRecursive(child);
        return count;
    }

    private int CountConvertedTexturesRecursive(TableCatNode node)
    {
        var count = 0;
        foreach (var mod in node.Mods)
        {
            var hasBackup = GetOrQueryModBackup(mod);
            if (!hasBackup)
                continue;
            if (_scannedByMod.TryGetValue(mod, out var files) && files != null && files.Count > 0)
            {
                _ = GetOrQueryModOriginalTotal(mod);
                if (_modPaths.TryGetValue(mod, out var modRoot) && !string.IsNullOrWhiteSpace(modRoot))
                {
                    if (_cachedPerModOriginalSizes.TryGetValue(mod, out var map) && map != null && map.Count > 0)
                    {
                        foreach (var f in files)
                        {
                            try
                            {
                                var rel = Path.GetRelativePath(modRoot, f).Replace('\\', '/');
                                if (map.ContainsKey(rel)) count++;
                            }
                            catch { }
                        }
                    }
                    else if (_cachedPerModSavings.TryGetValue(mod, out var s) && s != null && s.ComparedFiles > 0)
                    {
                        count += Math.Min(s.ComparedFiles, files.Count);
                    }
                }
            }
        }
        foreach (var child in node.Children.Values)
            count += CountConvertedTexturesRecursive(child);
        return count;
    }

    private List<string> CollectFilesRecursive(TableCatNode node, Dictionary<string, List<string>> visibleByMod)
    {
        var files = new List<string>();
        foreach (var mod in node.Mods)
        {
            List<string>? src = null;
            if (_scannedByMod.TryGetValue(mod, out var all) && all != null && all.Count > 0)
                src = all;
            else if (visibleByMod.TryGetValue(mod, out var modFiles) && modFiles != null && modFiles.Count > 0)
                src = modFiles;
            if (src != null)
            {
                for (int i = 0; i < src.Count; i++)
                    files.Add(src[i]);
            }
        }
        foreach (var child in node.Children.Values)
        {
            var sub = CollectFilesRecursive(child, visibleByMod);
            if (sub != null && sub.Count > 0)
            {
                for (int i = 0; i < sub.Count; i++)
                    files.Add(sub[i]);
            }
        }
        return files;
    }

    private List<string> CollectModsRecursive(TableCatNode node)
    {
        var mods = new List<string>();
        foreach (var mod in node.Mods)
        {
            if (!string.IsNullOrWhiteSpace(mod))
                mods.Add(mod);
        }

        foreach (var child in node.Children.Values)
        {
            var sub = CollectModsRecursive(child);
            if (sub != null && sub.Count > 0)
            {
                for (int i = 0; i < sub.Count; i++)
                    mods.Add(sub[i]);
            }
        }

        return mods;
    }

    private bool IsFolderFullySelected(TableCatNode node, Dictionary<string, List<string>> visibleByMod)
    {
        foreach (var mod in node.Mods)
        {
            var filesGuess = visibleByMod.TryGetValue(mod, out var files) ? files : null;
            int totalAll = GetTotalTexturesForMod(mod, filesGuess);
            var sc = _selectedCountByMod.TryGetValue(mod, out var c) ? c : 0;
            if (totalAll > 0)
            {
                if (sc < totalAll)
                    return false;
            }
            else
            {
                if (!_selectedEmptyMods.Contains(mod))
                    return false;
            }
        }
        foreach (var child in node.Children.Values)
        {
            if (!IsFolderFullySelected(child, visibleByMod))
                return false;
        }
        return true;
    }
}
