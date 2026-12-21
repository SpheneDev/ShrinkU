using Dalamud.Bindings.ImGui;
using System;
using System.Collections.Generic;
using System.Numerics;
using System.Linq;
using Dalamud.Interface;
using Dalamud.Interface.Utility.Raii;
using ShrinkU.Configuration;
namespace ShrinkU.UI;
public sealed partial class ConversionUI
{
    private void DrawFolderFlatRow_ViewImpl(FlatRow row, Dictionary<string, List<string>> visibleByMod)
    {
        var fullPath = row.FolderPath;
        var child = row.Node;
        ImGui.TableSetColumnIndex(0);
        var folderCellMin = ImGui.GetCursorScreenPos();
        var folderCellWidth = ImGui.GetColumnWidth();

        // Distinct rounded frame spanning the full row width: folder rows must be
        // recognizable as containers even when scanning the right side of the table.
        // Drawn first so all row content renders on top; exactly row-height tall.
        var frameCellPadX = ImGui.GetStyle().CellPadding.X;
        var frameCellPadY = ImGui.GetStyle().CellPadding.Y;
        var frameMin = new Vector2(folderCellMin.X - frameCellPadX + 1f + row.Depth * 16f, folderCellMin.Y - frameCellPadY + 1f);
        var frameMaxX = GetTableScrollbarLaneMinX() - FolderRowScrollbarLaneGap;
        var frameMax = new Vector2(frameMaxX, frameMin.Y + GetFlatRowVisualHeight() - 2f);
        // Table cells clip draw output at the column edge - escape that clip or the frame
        // could never span past the first column. Clip explicitly to the visible scroll
        // region instead: correct edge clipping while scrolling, no column clipping.
        var frameDrawList = ImGui.GetWindowDrawList();
        frameDrawList.PushClipRectFullScreen();
        frameDrawList.PushClipRect(_tableVisibleClipMin, _tableVisibleClipMax, false);
        frameDrawList.AddRectFilled(frameMin, frameMax, ImGui.GetColorU32(new Vector4(0.45f, 0.55f, 0.85f, 0.10f)), 4f);
        frameDrawList.AddRect(frameMin, frameMax, ImGui.GetColorU32(new Vector4(0.55f, 0.65f, 0.95f, 0.35f)), 4f, ImDrawFlags.None, 1f);
        frameDrawList.PopClipRect();
        frameDrawList.PopClipRect();

        ImGui.SetCursorPosX(ImGui.GetCursorPosX() + row.Depth * 16f);
        var catDefaultOpen = _filterPenumbraUsedOnly || _expandedFolders.Contains(fullPath);
        ImGui.SetNextItemOpen(catDefaultOpen, ImGuiCond.Always);
        ImGui.PushStyleColor(ImGuiCol.Header, Vector4.Zero);
        ImGui.PushStyleColor(ImGuiCol.HeaderHovered, Vector4.Zero);
        ImGui.PushStyleColor(ImGuiCol.HeaderActive, Vector4.Zero);
        var catOpen = ImGui.TreeNodeEx($"##cat-{fullPath}", ImGuiTreeNodeFlags.SpanFullWidth | ImGuiTreeNodeFlags.FramePadding | ImGuiTreeNodeFlags.NoTreePushOnOpen);
        ImGui.PopStyleColor(3);
        var rowHeight = GetFlatRowVisualHeight();
        var cellPaddingY = ImGui.GetStyle().CellPadding.Y;
        var folderHoverMin = new Vector2(folderCellMin.X, folderCellMin.Y - cellPaddingY);
        var folderHoverMax = new Vector2(folderCellMin.X + folderCellWidth, folderCellMin.Y - cellPaddingY + rowHeight);
        var folderHovered = ImGui.IsMouseHoveringRect(folderHoverMin, folderHoverMax, true);
        var folderSelected = IsFolderFullySelected(child, visibleByMod);
        if (folderHovered)
        {
            var hoverColor = folderSelected ? new Vector4(0.28f, 0.49f, 0.84f, 0.52f) : new Vector4(0.30f, 0.34f, 0.40f, 0.34f);
            ImGui.TableSetBgColor(ImGuiTableBgTarget.RowBg0, ImGui.GetColorU32(hoverColor));
        }
        var catToggled = ImGui.IsItemToggledOpen();
        if (catToggled)
        {
            if (catOpen) _expandedFolders.Add(fullPath);
            else _expandedFolders.Remove(fullPath);
        }
        ImGui.SameLine();
        var folderColor = new Vector4(0.70f, 0.80f, 1.00f, 1f);
        ImGui.PushFont(UiBuilder.IconFont);
        ImGui.TextColored(folderColor, (catOpen ? FontAwesomeIcon.FolderOpen : FontAwesomeIcon.Folder).ToIconString());
        ImGui.PopFont();
        ImGui.SameLine();
        if (!_folderCountsCache.TryGetValue(fullPath, out var cvals))
            cvals = (0, 0, 0, 0, 0);
        ImGui.TextColored(folderColor, $"{child.Name} (mods {cvals.modsConverted}/{cvals.modsTotal}, textures {cvals.texturesConverted}/{cvals.texturesTotal})");
        if (ImGui.IsItemHovered())
        {
            ImGui.BeginTooltip();
            ImGui.TextUnformatted($"mods: {cvals.modsConverted} of {cvals.modsTotal} done (all convertible textures BC7, or nothing convertible)");
            ImGui.TextUnformatted($"textures: {cvals.texturesConverted} of {cvals.texturesTotal} converted to BC7 (live header truth)");
            ImGui.TextUnformatted($"backups: {cvals.modsBackedUp} of {cvals.modsTotal} mods have a backup");
            if (_filterPenumbraUsedOnly)
                ImGui.TextUnformatted("Penumbra Used Only active: counts cover in-use textures only");
            ImGui.EndTooltip();
        }

        ImGui.TableSetColumnIndex(2);
        var fSig = string.Concat(_flatRowsSig, "|", _perModSavingsRevision.ToString());
        if (!string.Equals(_folderSizeCacheSig, fSig, StringComparison.Ordinal))
        {
            _folderSizeCache.Clear();
            _folderSizeCacheSig = fSig;
        }
        if (!_folderSizeCache.TryGetValue(fullPath, out var cached))
        {
            long orig = 0;
            long comp = 0;
            foreach (var m in child.Mods)
            {
                List<string>? filesForMod = null;
                if (_scannedByMod.TryGetValue(m, out var allFiles) && allFiles != null && allFiles.Count > 0)
                    filesForMod = allFiles;
                else if (visibleByMod.TryGetValue(m, out var visFiles) && visFiles != null)
                    filesForMod = visFiles;
                var totalAll = GetTotalTexturesForMod(m, filesForMod);
                if (totalAll <= 0) continue;
                var modOrig = GetOrQueryModOriginalTotal(m);
                if (modOrig > 0)
                    orig += modOrig;
                var hasBackupM = GetOrQueryModBackup(m);
                if (!hasBackupM) continue;
                var snap = _modStateSnapshot ?? _modStateService.Snapshot();
                if (snap.TryGetValue(m, out var st) && st != null && st.CurrentBytes > 0 && st.ComparedFiles > 0 && !st.InstalledButNotConverted)
                    comp += st.CurrentBytes;
                else if (_cachedPerModSavings.TryGetValue(m, out var stats) && stats != null && stats.CurrentBytes > 0 && stats.ComparedFiles > 0)
                {
                    var stx = snap.TryGetValue(m, out var s3) ? s3 : null;
                    if (!(stx != null && stx.InstalledButNotConverted))
                        comp += stats.CurrentBytes;
                }
            }
            cached = (orig, comp);
            _folderSizeCache[fullPath] = cached;
        }
        if (cached.orig > 0)
            DrawRightAlignedSize(cached.orig);
        else
            ImGui.TextUnformatted("");

        ImGui.TableSetColumnIndex(1);
        if (cached.comp > 0)
        {
            var color = cached.comp > cached.orig ? ShrinkUColors.WarningLight : _compressedTextColor;
            DrawRightAlignedSizeColored(cached.comp, color);
        }
        else
        {
            DrawRightAlignedTextColored("-", _compressedTextColor);
        }

        ImGui.TableSetColumnIndex(3);
        var folderMods = CollectModsRecursive(child)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .ToList();
        // Slots 1-4 are spacing dummies so the trash icon lands in the same fixed
        // slot-5 position as the mod-row delete buttons below it. The same right-align
        // offset the mod rows apply must be mirrored here or the vertical alignment breaks.
        var folderSlotBlockWidth = ActionSlotCount * ActionSlotWidth + (ActionSlotCount - 1f) * ActionSlotGap;
        var folderActionContentWidth = FixedActionColumnWidth;
        var folderSlotStartOffset = MathF.Max(0f, folderActionContentWidth - folderSlotBlockWidth);
        ImGui.SetCursorPosX(ImGui.GetCursorPosX() + folderSlotStartOffset);
        for (var slotSpacer = 0; slotSpacer < ActionSlotCount - 1; slotSpacer++)
        {
            if (slotSpacer > 0) ImGui.SameLine(0f, ActionSlotGap);
            ImGui.Dummy(new Vector2(ActionSlotWidth, 1f));
        }
        ImGui.SameLine(0f, ActionSlotGap);
        using (var _dDeleteFolder = ImRaii.Disabled(ActionsDisabled() || folderMods.Count == 0))
        {
            if (DrawGlowActionButton($"##delete-folder-{fullPath}", FontAwesomeIcon.Trash, ActionSlotWidth, new Vector4(0.90f, 0.55f, 0.55f, 1f), folderMods.Count > 0 && !ActionsDisabled()))
            {
                if (ImGui.GetIO().KeyCtrl)
                    TryDeleteSelectedEntriesAndBackups(folderMods, "delete-folder-ctrl");
                else
                    SetStatus("Hold CTRL while clicking folder trash to delete all mod entries in this folder.");
            }
        }
        if (ImGui.IsItemHovered(ImGuiHoveredFlags.AllowWhenDisabled))
        {
            if (folderMods.Count == 0)
                ImGui.SetTooltip("No mods found in this folder.");
            else
                ImGui.SetTooltip("Hold CTRL and click to delete all mod entries and backups in this folder.");
        }
    }
}
