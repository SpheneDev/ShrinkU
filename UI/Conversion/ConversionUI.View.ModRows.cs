using Dalamud.Bindings.ImGui;
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Numerics;
using System.Threading;
using System.Threading.Tasks;
using System.Linq;
using Microsoft.Extensions.Logging;
using Dalamud.Interface;
using Dalamud.Interface.Utility.Raii;
using ShrinkU.Configuration;
using ShrinkU.Helpers;
using ShrinkU.Services;
namespace ShrinkU.UI;
public sealed partial class ConversionUI
{
    // Backgroundless icon action button: invisible interaction box, glyph-only rendering.
    // Hover gives the glyph itself a modest glow (offset alpha passes + brighter core) -
    // never a frame or button background. Hover is detected manually so the visual works
    // inside Disabled scopes as well; clicking still follows the normal item interaction.
    private bool DrawGlowActionButton(string id, FontAwesomeIcon icon, float width, Vector4 accent, bool enabledVisual)
    {
        var height = ImGui.GetFrameHeight();
        var boxMin = ImGui.GetCursorScreenPos();
        var clicked = ImGui.InvisibleButton(id, new Vector2(width, height));
        var boxMax = boxMin + new Vector2(width, height);
        var hovered = ImGui.IsMouseHoveringRect(boxMin, boxMax, false) && !ImGui.IsPopupOpen(string.Empty, ImGuiPopupFlags.AnyPopup);
        var active = hovered && ImGui.IsMouseDown(ImGuiMouseButton.Left);
        ImGui.PushFont(UiBuilder.IconFont);
        var glyph = icon.ToIconString();
        var glyphSize = ImGui.CalcTextSize(glyph);
        var glyphPos = new Vector2(boxMin.X + (width - glyphSize.X) * 0.5f, boxMin.Y + (height - glyphSize.Y) * 0.5f);
        var drawList = ImGui.GetWindowDrawList();
        Vector4 core;
        if (!enabledVisual)
        {
            core = new Vector4(accent.X, accent.Y, accent.Z, 0.22f);
        }
        else if (active)
        {
            core = new Vector4(MathF.Min(1f, accent.X * 1.25f), MathF.Min(1f, accent.Y * 1.25f), MathF.Min(1f, accent.Z * 1.25f), 1f);
        }
        else if (hovered)
        {
            core = new Vector4(MathF.Min(1f, accent.X * 1.35f), MathF.Min(1f, accent.Y * 1.35f), MathF.Min(1f, accent.Z * 1.35f), 1f);
        }
        else
        {
            core = new Vector4(accent.X, accent.Y, accent.Z, 0.78f);
        }
        if (enabledVisual && hovered)
        {
            var glowColor = ImGui.GetColorU32(new Vector4(accent.X, accent.Y, accent.Z, active ? 0.34f : 0.22f));
            drawList.AddText(glyphPos + new Vector2(1f, 0f), glowColor, glyph);
            drawList.AddText(glyphPos + new Vector2(-1f, 0f), glowColor, glyph);
            drawList.AddText(glyphPos + new Vector2(0f, 1f), glowColor, glyph);
            drawList.AddText(glyphPos + new Vector2(0f, -1f), glowColor, glyph);
        }
        drawList.AddText(glyphPos, ImGui.GetColorU32(core), glyph);
        ImGui.PopFont();
        return clicked;
    }

    private void DrawModFlatRow_ViewImpl(FlatRow row, Dictionary<string, List<string>> visibleByMod)
    {
        var mod = row.Mod;
        var files = visibleByMod.TryGetValue(mod, out var list) ? list : new List<string>();
        var isOrphan = _orphaned.Any(x => string.Equals(x.ModFolderName, mod, StringComparison.OrdinalIgnoreCase));
        var hasBackup = GetOrQueryModBackup(mod);
        var excluded = IsModConfigExcluded(mod);
        int totalAll = GetTotalTexturesForMod(mod, files);
        var modStateEarly = (_modStateSnapshot ?? _modStateService.Snapshot()).TryGetValue(mod, out var msEarly) ? msEarly : null;
        var compressedMeasuredEarly = !isOrphan && hasBackup && modStateEarly != null && modStateEarly.CurrentBytes > 0 && !modStateEarly.InstalledButNotConverted;
        var noBenefitRow = !_filterPenumbraUsedOnly && !isOrphan && totalAll > 0 && !compressedMeasuredEarly && IsNoBenefitRow(mod);
        int convertedAll = 0;
        if (totalAll > 0)
        {
            if (_cachedPerModSavings.TryGetValue(mod, out var s2) && s2 != null && s2.ComparedFiles > 0)
                convertedAll = Math.Min(s2.ComparedFiles, totalAll);
            else if (_modStateSnapshot != null && _modStateSnapshot.TryGetValue(mod, out var ms) && ms != null && ms.ComparedFiles > 0)
                convertedAll = Math.Min(ms.ComparedFiles, totalAll);
        }
        ShrinkU.Services.ModStateEntry? modState = null;
        if (_modStateSnapshot != null)
            _modStateSnapshot.TryGetValue(mod, out modState);
        if (modState != null && modState.InstalledButNotConverted)
            convertedAll = 0;
        // Display truth: the backup-comparison count cannot reflect files that were
        // reinstalled/updated/restored after conversion - the inventory reads live headers.
        var displayConverted = convertedAll;
        var invSnapRow = _inventoryService?.Snapshot;
        if (invSnapRow != null && invSnapRow.ByMod.TryGetValue(mod, out var invRow) && invRow != null && invRow.FileCount > 0)
            displayConverted = Math.Min(invRow.OptimalCompressedFiles, totalAll);
        long usedOnlyOrigVram = 0;
        long usedOnlyCurVram = 0;
        var usedOnlySizesBacked = false;
        if (_filterPenumbraUsedOnly && !isOrphan)
        {
            GetUsedOnlyCounts(mod, files, out var usedTotal, out var usedConverted, out var usedInventoryBacked);
            if (usedTotal > 0)
            {
                totalAll = usedTotal;
                if (usedInventoryBacked)
                {
                    displayConverted = Math.Min(usedConverted, totalAll);
                    convertedAll = displayConverted;
                }
            }
            GetUsedOnlyVramSums(mod, out usedOnlyOrigVram, out usedOnlyCurVram, out var usedOnlyCovered);
            usedOnlySizesBacked = usedOnlyCovered > 0;
        }
        var isNonConvertible = totalAll == 0;

        ImGui.TableSetColumnIndex(0);
        var modCellMin = ImGui.GetCursorScreenPos();
        var modCellWidth = ImGui.GetColumnWidth();
        var cellPaddingY = ImGui.GetStyle().CellPadding.Y;
        var centeredTextOffsetY = GetFlatRowCenteredTextOffsetY();
        var modRowCursor = ImGui.GetCursorPos();
        ImGui.SetCursorPos(new Vector2(modRowCursor.X + row.Depth * 16f + (row.Depth > 0 ? 12f : 0f), modRowCursor.Y + centeredTextOffsetY));
        var nodeFlags = ImGuiTreeNodeFlags.NoTreePushOnOpen | ImGuiTreeNodeFlags.SpanFullWidth;
        if (!_configService.Current.ShowModFilesInOverview)
            nodeFlags |= ImGuiTreeNodeFlags.Leaf | ImGuiTreeNodeFlags.NoTreePushOnOpen;
        string header;
        if (hasBackup)
            header = ShrinkU.Helpers.ConversionUiHelpers.FormatHeader(ResolveModDisplayName(mod), displayConverted, totalAll);
        else
            header = string.Concat(ResolveModDisplayName(mod), " (", totalAll.ToString(), ")");
        var open = _expandedMods.Contains(mod);
        ImGui.SetNextItemOpen(open, ImGuiCond.Always);
        if (excluded)
            header = string.Concat(header, " [Excluded]");
        var expandableFiles = _configService.Current.ShowModFilesInOverview && files.Count > 0;
        var iconCursorPos = ImGui.GetCursorPos();
        var iconCellWidth = MathF.Max(16f, ImGui.GetFrameHeight() - 2f);
        var iconText = FontAwesomeIcon.Cube.ToIconString();
        if (expandableFiles)
            ImGui.SetCursorPosX(iconCursorPos.X + iconCellWidth + ImGui.GetStyle().ItemInnerSpacing.X);
        ImGui.PushStyleColor(ImGuiCol.Header, Vector4.Zero);
        ImGui.PushStyleColor(ImGuiCol.HeaderHovered, Vector4.Zero);
        ImGui.PushStyleColor(ImGuiCol.HeaderActive, Vector4.Zero);
        open = ImGui.TreeNodeEx($"{header}##mod-{mod}", nodeFlags);
        ImGui.PopStyleColor(3);
        var modHeaderRightX = ImGui.GetItemRectMax().X;
        var modToggled = ImGui.IsItemToggledOpen();
        var modHeaderClicked = ImGui.IsItemClicked(ImGuiMouseButton.Left);
        if (modToggled)
        {
            if (open) _expandedMods.Add(mod);
            else _expandedMods.Remove(mod);
        }
        if (ImGui.BeginPopupContextItem($"modctx-{mod}"))
        {
            if (ImGui.MenuItem("Open in Penumbra"))
            {
                try { _conversionService.OpenModInPenumbra(mod, null); }
                catch (Exception ex) { _logger.LogError(ex, "OpenModInPenumbra failed for {mod}", mod); }
            }
            if (ImGui.MenuItem("Open Penumbra mod folder"))
            {
                var targetMod = mod;
                _ = Task.Run(() =>
                {
                    try
                    {
                        string? abs = null;
                        var snap = _modStateSnapshot ?? _modStateService.Snapshot();
                        if (snap.TryGetValue(targetMod, out var ms) && ms != null && !string.IsNullOrWhiteSpace(ms.ModAbsolutePath))
                            abs = ms.ModAbsolutePath;
                        else
                            abs = _backupService.GetModAbsolutePath(targetMod);
                        if (!string.IsNullOrWhiteSpace(abs) && Directory.Exists(abs))
                            Process.Start(new ProcessStartInfo { FileName = "explorer.exe", Arguments = abs, UseShellExecute = true });
                    }
                    catch (Exception ex) { _logger.LogError(ex, "Open mod folder failed for {mod}", targetMod); }
                });
            }
            if (ImGui.MenuItem("Open Shrinku backup folder"))
            {
                var targetMod2 = mod;
                _ = Task.Run(() =>
                {
                    try
                    {
                        var root = _configService.Current.BackupFolderPath;
                        var dir = string.IsNullOrWhiteSpace(root) ? string.Empty : Path.Combine(root, targetMod2);
                        if (!string.IsNullOrWhiteSpace(dir) && Directory.Exists(dir))
                            Process.Start(new ProcessStartInfo { FileName = "explorer.exe", Arguments = dir, UseShellExecute = true });
                    }
                    catch (Exception ex) { _logger.LogError(ex, "Open backup folder failed for {mod}", targetMod2); }
                });
            }
            var isExcluded = _configService.Current.ExcludedMods != null && _configService.Current.ExcludedMods.Contains(mod);
            if (!isExcluded)
            {
                if (ImGui.MenuItem("Exclude from conversion"))
                {
                    try { _configService.Current.ExcludedMods ??= new HashSet<string>(StringComparer.OrdinalIgnoreCase); _configService.Current.ExcludedMods.Add(mod); _configService.Save(); }
                    catch (Exception ex) { _logger.LogError(ex, "Failed to exclude mod {mod}", mod); }
                }
            }
            else
            {
                if (ImGui.MenuItem("Include in conversion"))
                {
                    try { _configService.Current.ExcludedMods ??= new HashSet<string>(StringComparer.OrdinalIgnoreCase); _ = _configService.Current.ExcludedMods.Remove(mod); _configService.Save(); }
                    catch (Exception ex) { _logger.LogError(ex, "Failed to include mod {mod}", mod); }
                }
            }
            var hasTexBk = GetOrQueryModTextureBackup(mod);
            using (var _d = ImRaii.Disabled(!hasTexBk))
            {
            if (ImGui.MenuItem("Restore textures"))
            {
                StartLatestTextureRestoreForMod(mod, "restore-flat-context", "RedrawPlayer after flat restore failed");
            }
            }
            if (!hasTexBk) ShowTooltip("No texture backups available for this mod.");
            if (ImGui.MenuItem("Restore PMP"))
            {
                TryStartPmpRestoreNewest(mod, "pmp-restore-flat-context-newest", false, true, false, false, true);
            }
            ImGui.EndPopup();
        }

        var cursorAfterHeader = ImGui.GetCursorPos();
        var modUsedByPenumbra = IsModUsedByPenumbra(mod, modState);
        ImGui.SetCursorPos(cursorAfterHeader);
        var eyeHovered = DrawPenumbraUsedIndicator(mod, modState, totalAll);
        var cursorAfterEye = ImGui.GetCursorPos();
        var warningIconY = modCellMin.Y + centeredTextOffsetY;
        var warningIconX = modHeaderRightX + ImGui.GetStyle().ItemSpacing.X;
        if (modUsedByPenumbra)
            warningIconX = MathF.Max(warningIconX, ImGui.GetItemRectMax().X + ImGui.GetStyle().ItemSpacing.X);
        if (IsModInefficient(mod))
        {
            ImGui.SetCursorScreenPos(new Vector2(warningIconX, warningIconY));
            ImGui.PushFont(UiBuilder.IconFont);
            ImGui.TextColored(ShrinkUColors.WarningLight, FontAwesomeIcon.ExclamationTriangle.ToIconString());
            ImGui.PopFont();
            if (ImGui.IsItemHovered())
                ImGui.SetTooltip("This mod becomes larger after conversion");
            warningIconX = ImGui.GetItemRectMax().X + ImGui.GetStyle().ItemSpacing.X;
        }
        if (hasBackup && _cachedPerModSavings.TryGetValue(mod, out var noteStats1) && noteStats1 != null && noteStats1.OriginalBytes > 0 && noteStats1.CurrentBytes > noteStats1.OriginalBytes)
        {
            ImGui.SetCursorScreenPos(new Vector2(warningIconX, warningIconY));
            ImGui.PushFont(UiBuilder.IconFont);
            ImGui.TextColored(ShrinkUColors.WarningLight, FontAwesomeIcon.ExclamationTriangle.ToIconString());
            ImGui.PopFont();
            if (ImGui.IsItemHovered())
                ImGui.SetTooltip("This mod is smaller when not converted");
        }
        if (expandableFiles)
        {
            ImGui.SetCursorPos(iconCursorPos);
        }
        else
        {
            var bulletSlotCenterX = iconCursorPos.X + ImGui.GetFrameHeight() * 0.5f;
            var glyphW = ImGui.CalcTextSize(FontAwesomeIcon.Cube.ToIconString()).X;
            ImGui.SetCursorPos(new Vector2(bulletSlotCenterX - glyphW * 0.5f, iconCursorPos.Y));
        }
        ImGui.PushFont(UiBuilder.IconFont);
        Vector4 iconColor = new Vector4(1f, 1f, 1f, 1f);
        if (_modEnabledStates.TryGetValue(mod, out var stEnabledPre) && stEnabledPre.Enabled)
            iconColor = new Vector4(0.40f, 0.85f, 0.40f, 1f);
        if (excluded)
            iconColor = new Vector4(0.85f, 0.60f, 0.20f, 1f);
        ImGui.TextColored(iconColor, iconText);
        ImGui.PopFont();
        ImGui.SetCursorPos(cursorAfterEye);
        

        bool modSelected = IsModSelected(mod, visibleByMod);
        var automaticMode = _configService.Current.TextureProcessingMode == TextureProcessingMode.Automatic;
        var disableCheckbox = excluded || (automaticMode && !isOrphan && (convertedAll >= totalAll));
        string disableReason = string.Empty;
        if (disableCheckbox)
        {
            if (excluded)
                disableReason = "Mod excluded.";
            else if (automaticMode && !isOrphan && (convertedAll >= totalAll))
                disableReason = "All textures already converted.";
            else if (!isNonConvertible && files.Count == 0)
                disableReason = string.Empty;
            else if (isNonConvertible)
                disableReason = "Mod has no textures.";
        }
        var anyPopupOpen = ImGui.IsPopupOpen(string.Empty, ImGuiPopupFlags.AnyPopup);
        var rowHeight = GetFlatRowVisualHeight();
        var modCellHoverMin = new Vector2(modCellMin.X, modCellMin.Y - cellPaddingY);
        var modCellHoverMax = new Vector2(modCellMin.X + modCellWidth, modCellMin.Y - cellPaddingY + rowHeight);
        var hoveredModCell = ImGui.IsMouseHoveringRect(modCellHoverMin, modCellHoverMax, true) && !anyPopupOpen;
        if (hoveredModCell)
        {
            var hoverColor = modSelected ? new Vector4(0.28f, 0.49f, 0.84f, 0.52f) : new Vector4(0.30f, 0.34f, 0.40f, 0.34f);
            ImGui.TableSetBgColor(ImGuiTableBgTarget.RowBg0, ImGui.GetColorU32(hoverColor));
        }
        if (hoveredModCell && !eyeHovered)
        {
            bool hasPmp = false;
            long origBytesTip = 0;
            long compBytesTip = 0;
            int comparedFilesTip = 0;
            var snap = _modStateSnapshot ?? _modStateService.Snapshot();
            if (snap.TryGetValue(mod, out var ms) && ms != null)
            {
                hasPmp = ms.HasPmpBackup;
                origBytesTip = ms.OriginalBytes;
                compBytesTip = ms.CurrentBytes;
                comparedFilesTip = ms.ComparedFiles;
            }
            else
            {
                hasPmp = GetOrQueryModPmp(mod);
                origBytesTip = GetOrQueryModOriginalTotal(mod);
                if (!isOrphan && _cachedPerModSavings.TryGetValue(mod, out var tipStats) && tipStats != null)
                    compBytesTip = Math.Max(0, tipStats.CurrentBytes);
            }

            float reductionPctTip = 0f;
            if (origBytesTip > 0 && compBytesTip > 0)
                reductionPctTip = MathF.Max(0f, (float)(origBytesTip - compBytesTip) / origBytesTip * 100f);

            ImGui.BeginTooltip();
            ImGui.TextUnformatted($"{ResolveModDisplayName(mod)}");
            ImGui.Separator();
            ImGui.TextUnformatted($"Penumbra ModDir: {mod}");
            ImGui.TextUnformatted($"Used by Penumbra: {(IsModUsedByPenumbra(mod, modState) ? "Yes" : "No")}");
            var showConvertedCountTip = hasBackup && !(modState != null && modState.InstalledButNotConverted);
            var invSnapTip = _inventoryService?.Snapshot;
            if (invSnapTip != null && invSnapTip.ByMod.TryGetValue(mod, out var invTip) && invTip.FileCount > 0)
            {
                // Live truth from texture headers: the backup-comparison count cannot reflect
                // files that were reinstalled/updated/restored after conversion.
                // displayConverted already carries the used-only adjustment when the filter is on.
                ImGui.TextUnformatted($"Textures: {displayConverted}/{totalAll} converted to BC7");
            }
            else
            {
                ImGui.TextUnformatted($"Textures: {(showConvertedCountTip ? convertedAll : 0)}/{totalAll} tracked in backup");
            }
            if (_filterPenumbraUsedOnly && !isOrphan)
            {
                ImGui.TextUnformatted("Counts limited to textures currently in use (Penumbra Used Only filter active)");
                ImGui.TextUnformatted("Sizes are VRAM of in-use textures only; uncompressed sizes of already-converted files are reconstructed estimates (32bpp mip-chain math)");
            }
            if (comparedFilesTip > 0)
                ImGui.TextUnformatted($"Compared: {comparedFilesTip}");
            var exclInfo = _conversionService.GetUiExclusionInfo(mod);
            if (exclInfo != null)
            {
                if (exclInfo.UiFilteredCount > 0)
                    ImGui.TextUnformatted($"Interface textures: {exclInfo.UiFilteredCount} present (ui/ or common/font/ game paths) - never converted, never counted");
                if (exclInfo.OrphanFilteredCount > 0)
                    ImGui.TextUnformatted($"Orphan files: {exclInfo.OrphanFilteredCount} without redirection - never loaded by the game, excluded");
            }
            var tipOrig = origBytesTip;
            var tipComp = compBytesTip;
            if (usedOnlySizesBacked)
            {
                tipOrig = usedOnlyOrigVram;
                tipComp = usedOnlyCurVram;
            }
            if (noBenefitRow)
                ImGui.TextUnformatted("No conversion benefit: inventory proves BC7 would not help these textures - size is the real texture footprint, compression not applicable");
            var tipReduction = tipOrig > 0 && tipComp > 0 ? MathF.Max(0f, (float)(tipOrig - tipComp) / tipOrig * 100f) : reductionPctTip;
            ImGui.TextUnformatted($"Uncompressed: {FormatSize(tipOrig)}");
            var compText = tipComp > 0 ? $"{FormatSize(tipComp)} ({tipReduction:0.00}% reduction)" : "-";
            ImGui.TextUnformatted($"Compressed: {compText}");
            var texturesEnabled = _configService.Current.EnableBackupBeforeConversion;
            var pmpEnabled = _configService.Current.EnableFullModBackupBeforeConversion;
            string backupText = (hasBackup && hasPmp && texturesEnabled && pmpEnabled) ? "Tex, PMP" : (hasPmp ? "PMP" : (hasBackup ? "Textures" : "None"));
            ImGui.TextUnformatted($"Backups: {backupText}");

            string ver = string.Empty;
            string auth = string.Empty;
            if (snap.TryGetValue(mod, out var ms2) && ms2 != null)
            {
                ver = ms2.CurrentVersion ?? string.Empty;
                auth = ms2.CurrentAuthor ?? string.Empty;
            }
            if (string.IsNullOrWhiteSpace(ver) || string.IsNullOrWhiteSpace(auth))
            {
                var meta = GetOrQueryModPmpMeta(mod);
                if (meta.HasValue)
                {
                    if (string.IsNullOrWhiteSpace(ver)) ver = meta.Value.version;
                    if (string.IsNullOrWhiteSpace(auth)) auth = meta.Value.author;
                }
            }
            if (string.IsNullOrWhiteSpace(ver) || string.IsNullOrWhiteSpace(auth))
            {
                var zmeta = GetOrQueryModZipMeta(mod);
                if (zmeta.HasValue)
                {
                    if (string.IsNullOrWhiteSpace(ver)) ver = zmeta.Value.version;
                    if (string.IsNullOrWhiteSpace(auth)) auth = zmeta.Value.author;
                }
            }
            if (!string.IsNullOrWhiteSpace(ver)) ImGui.TextUnformatted($"Version: {ver}");
            if (!string.IsNullOrWhiteSpace(auth)) ImGui.TextUnformatted($"Author: {auth}");
            AppendVramTooltipLines(mod);
            ImGui.Separator();
            if (disableCheckbox)
                ImGui.TextUnformatted(string.IsNullOrEmpty(disableReason) ? "Selection disabled." : disableReason);
            else
                ImGui.TextUnformatted("Selection: click row, CTRL for toggle, SHIFT for range.");
            ImGui.EndTooltip();
        }

        ImGui.TableSetColumnIndex(2);
        var col2Cursor = ImGui.GetCursorPos();
        ImGui.SetCursorPosY(col2Cursor.Y + centeredTextOffsetY);
        long modOriginalBytes = modState != null && modState.OriginalBytes > 0 ? modState.OriginalBytes : GetOrQueryModOriginalTotal(mod);
        var usedFilterSuppressesSizes = false;
        if (_filterPenumbraUsedOnly && !isOrphan)
        {
            if (usedOnlySizesBacked)
                modOriginalBytes = usedOnlyOrigVram;
            else
                usedFilterSuppressesSizes = true;
        }
        // Owner compromise: rows without conversion benefit keep their real texture
        // footprint visible (inventory VRAM truth) instead of blanking - the textures
        // exist and occupy VRAM, but compressed must show not-compressible explicitly.
        var hideStatsForNoTextures = totalAll == 0 || usedFilterSuppressesSizes;
        if (noBenefitRow)
        {
            var footprint = GetModInventoryVram(mod);
            if (footprint > 0)
                DrawRightAlignedSize(footprint);
            else
                ImGui.TextUnformatted("");
        }
        else if (hideStatsForNoTextures || modOriginalBytes <= 0)
            ImGui.TextUnformatted("");
        else
            DrawRightAlignedSize(modOriginalBytes);

        ImGui.TableSetColumnIndex(1);
        var col1Cursor = ImGui.GetCursorPos();
        ImGui.SetCursorPosY(col1Cursor.Y + centeredTextOffsetY);
        long modCurrentBytes = 0;
        var hideCompressed = modState != null && modState.InstalledButNotConverted;
        if (!isOrphan && hasBackup && modState != null && modState.CurrentBytes > 0 && !hideCompressed)
            modCurrentBytes = modState.CurrentBytes;
        if (usedOnlySizesBacked)
            modCurrentBytes = usedOnlyCurVram;
        else if (usedFilterSuppressesSizes)
            modCurrentBytes = 0;
        if (hideStatsForNoTextures)
            ImGui.TextUnformatted("");
        else if (noBenefitRow && modCurrentBytes <= 0)
        {
            DrawRightAlignedTextColored("n/a", _compressedTextColor);
            if (ImGui.IsItemHovered())
                ImGui.SetTooltip("Not compressible: the inventory proves BC7 compression would not benefit these textures.");
        }
        else if (modCurrentBytes <= 0)
            DrawRightAlignedTextColored("-", _compressedTextColor);
        else
        {
            var color = modCurrentBytes > modOriginalBytes ? ShrinkUColors.WarningLight : _compressedTextColor;
            DrawRightAlignedSizeColored(modCurrentBytes, color);
        }

        ImGui.TableSetColumnIndex(3);
        var hasTexBackup = GetOrQueryModTextureBackup(mod);
        var hasPmpBackup = GetOrQueryModPmp(mod);
        var anyBackup = hasBackup || hasTexBackup || hasPmpBackup;
        var autoMode = _configService.Current.TextureProcessingMode == TextureProcessingMode.Automatic;
        var rowCaps = EvaluateModCapabilities(mod);
        var modBenefit = ConversionHasBenefit(mod);

        // Fixed action slots: every button is ALWAYS rendered at its own position regardless
        // of applicability - positions never shift. Inapplicable actions render disabled with
        // an explanatory tooltip. Slot order: Convert, Restore, Backup, Reinstall/Install, Delete.
        var convertApplicable = rowCaps.CanConvert && !isOrphan;
        var restoreApplicable = RestoreActionPolicy.CanRestoreBackup(hasTexBackup, hasPmpBackup, isOrphan);
        var backupApplicable = !isOrphan && !anyBackup;
        var reinstallApplicable = !isOrphan && hasPmpBackup && totalAll == 0;
        var canInstall = false;
        if (isOrphan && hasPmpBackup)
        {
            try
            {
                var info = _orphaned.FirstOrDefault(x => string.Equals(x.ModFolderName, mod, StringComparison.OrdinalIgnoreCase));
                canInstall = info != null && !string.IsNullOrWhiteSpace(info.LatestPmpPath);
            }
            catch (Exception ex) { _logger.LogError(ex, "Resolve install capability failed for {mod}", mod); canInstall = false; }
        }
        var installApplicable = isOrphan && hasPmpBackup && canInstall;
        var installSlotShown = isOrphan;
        var deleteApplicable = anyBackup;

        const float slotWidth = ActionSlotWidth;
        var slotBlockWidth = ActionSlotCount * slotWidth + (ActionSlotCount - 1f) * ActionSlotGap;
        var actionContentWidth = FixedActionColumnWidth;
        var slotStartOffset = MathF.Max(0f, actionContentWidth - slotBlockWidth);
        ImGui.SetCursorPosX(ImGui.GetCursorPosX() + slotStartOffset);
        var slotRendered = false;
        void BeginSlot()
        {
            if (slotRendered) ImGui.SameLine(0f, ActionSlotGap);
            slotRendered = true;
        }

        // Slot 1: Convert
        BeginSlot();
        using (var _dConvert = ImRaii.Disabled(ActionsDisabled() || !convertApplicable || excluded))
        {
            var convertClicked = DrawGlowActionButton($"##convert-{mod}", FontAwesomeIcon.Compress, slotWidth, ShrinkUColors.ConvertButton, convertApplicable && !excluded && !ActionsDisabled());
            if (convertClicked && convertApplicable && !excluded)
            {
                List<string>? allFilesForMod = null;
                if (_scannedByMod.TryGetValue(mod, out var all) && all != null && all.Count > 0)
                    allFilesForMod = all;
                ResetConversionProgress();
                ResetRestoreProgress();
                _ = Task.Run(async () =>
                {
                    var all = allFilesForMod;
                    if (all == null || all.Count == 0)
                    {
                        try
                        {
                            var scanned = await _conversionService.GetModTextureFilesAsync(mod).ConfigureAwait(false);
                            all = scanned ?? new List<string>();
                            _uiThreadActions.Enqueue(() => { _scannedByMod[mod] = all; _needsUIRefresh = true; });
                        }
                        catch (Exception ex) { _logger.LogError(ex, "GetModTextureFilesAsync failed for {mod}", mod); }
                    }
                    var toConvert = BuildToConvert(all ?? new List<string>());
                    await _conversionService.StartConversionAsync(toConvert).ConfigureAwait(false);
                });
            }
        }
        if (ImGui.IsItemHovered(ImGuiHoveredFlags.AllowWhenDisabled))
            ShowTooltip(!convertApplicable
                ? (!modBenefit ? "Conversion not applicable: the inventory proves BC7 would not benefit these textures." : isOrphan ? "Conversion not applicable for orphaned backup entries." : "Nothing to convert right now.")
                : excluded ? "Mod excluded in settings."
                : ActionsDisabled() ? "Processing in progress."
                : "Convert: compress the uncompressed textures of this mod to BC7.");

        // Slot 2: Restore
        BeginSlot();
        var restorePopupTextColor = ImGui.GetStyle().Colors[(int)ImGuiCol.Text];
        var restoreDisabledByAuto = autoMode && !isOrphan;
        using (var _dRestore = ImRaii.Disabled(ActionsDisabled() || !restoreApplicable || excluded || restoreDisabledByAuto))
        {
            var restoreClicked = DrawGlowActionButton($"##restore-{mod}", FontAwesomeIcon.Undo, slotWidth, ShrinkUColors.RestoreButton, restoreApplicable && !excluded && !ActionsDisabled());
            if (restoreClicked && restoreApplicable && !excluded && !restoreDisabledByAuto)
            {
                var hasPmpForClick = GetOrQueryModPmp(mod);
                if (hasPmpForClick)
                    ImGui.OpenPopup($"restorectx-{mod}");
                else
                    StartLatestTextureRestoreForMod(mod, "restore-flat", "RedrawPlayer after restore failed");
            }
        }
        var restoreEnabledTooltip = hasPmpBackup
            ? hasTexBackup
                ? "Restore: choose texture restoration or full mod PMP restoration."
                : "Restore: open full mod PMP restoration options."
            : "Restore: bring back the uncompressed original files of this mod.";
        if (ImGui.IsItemHovered(ImGuiHoveredFlags.AllowWhenDisabled))
            ShowTooltip(!restoreApplicable
                ? (!anyBackup ? "Restore not applicable: no backup exists for this mod." : "Restore not applicable for orphaned backup entries - use install instead.")
                : excluded ? "Mod excluded in settings."
                : restoreDisabledByAuto ? "Automatic mode: restore disabled for installed mods."
                : ActionsDisabled() ? "Processing in progress."
                : restoreEnabledTooltip);
        if (restoreApplicable && ImGui.BeginPopup($"restorectx-{mod}"))
        {
            using var _popupText = ImRaii.PushColor(ImGuiCol.Text, restorePopupTextColor);
            var hasTexBk = GetOrQueryModTextureBackup(mod);
            using (var _d2 = ImRaii.Disabled(!hasTexBk))
            {
                if (ImGui.MenuItem("Restore textures"))
                    StartLatestTextureRestoreForMod(mod, "restore-flat-context", "RedrawPlayer after flat restore failed");
            }
            if (ImGui.MenuItem("Restore PMP"))
                TryStartPmpRestoreNewest(mod, "pmp-restore-flat-context-newest", false, true, false, false, true);
            ImGui.EndPopup();
        }

        // Slot 3: Backup
        BeginSlot();
        using (var _dBackup = ImRaii.Disabled(ActionsDisabled() || !backupApplicable))
        {
            var backupClicked = DrawGlowActionButton($"##backup-{mod}", FontAwesomeIcon.Save, slotWidth, ShrinkUColors.Accent, backupApplicable && !excluded && !ActionsDisabled());
            if (backupClicked && backupApplicable)
            {
                _running = true;
                ResetBothProgress();
                SetStatus($"Creating full mod backup (PMP) for {mod}");
                var progress = new Progress<(string,int,int)>(e => { _currentTexture = e.Item1; _backupIndex = e.Item2; _backupTotal = e.Item3; });
                _ = _backupService.CreateFullModBackupAsync(mod, progress, CancellationToken.None)
                    .ContinueWith(t =>
                    {
                        var success = t.Status == TaskStatus.RanToCompletion && t.Result;
                        _uiThreadActions.Enqueue(() => { SetStatus(success ? $"Backup completed for {mod}" : $"Backup failed for {mod}"); });
                        try { RefreshModState(mod, "manual-pmp-backup-button"); }
                        catch (Exception ex) { _logger.LogError(ex, "RefreshModState after manual PMP backup failed for {mod}", mod); }
                        _ = _backupService.ComputeSavingsForModAsync(mod).ContinueWith(ps =>
                        {
                            if (ps.Status == TaskStatus.RanToCompletion)
                            {
                                try { _cachedPerModSavings[mod] = ps.Result; } catch { }
                                _uiThreadActions.Enqueue(() => { _perModSavingsRevision++; _footerTotalsDirty = true; _needsUIRefresh = true; });
                            }
                        }, TaskScheduler.Default);
                        _ = _backupService.HasBackupForModAsync(mod).ContinueWith(async bt =>
                        {
                            if (bt.Status == TaskStatus.RanToCompletion)
                            {
                                bool any = bt.Result;
                                try
                                {
                                    var hasPmp = await _backupService.HasPmpBackupForModAsync(mod).ConfigureAwait(false);
                                    any = any || hasPmp;
                                }
                                catch (Exception ex) { _logger.LogError(ex, "HasPmpBackup check failed for {mod}", mod); }
                                _cacheService.SetModHasBackup(mod, any);
                                _modsWithPmpCache[mod] = true;
                            }
                        }, TaskScheduler.Default).Unwrap().ContinueWith(t => { if (t.IsFaulted) _logger.LogError(t.Exception, "HasBackupForModAsync continuation failed for {mod}", mod); }, TaskScheduler.Default);
                        _uiThreadActions.Enqueue(() => { _running = false; ResetBothProgress(); });
                    }, TaskScheduler.Default);
            }
        }
        if (ImGui.IsItemHovered(ImGuiHoveredFlags.AllowWhenDisabled))
            ShowTooltip(!backupApplicable
                ? (anyBackup ? "Backup not applicable: a backup already exists for this mod." : "Backup not applicable for orphaned entries.")
                : ActionsDisabled() ? "Processing in progress."
                : !modBenefit ? "Create a full mod backup (PMP). Conversion is not offered: the inventory proves these textures would not benefit from BC7."
                : "Create a full mod backup (PMP).");

        // Slot 4: Reinstall/Install
        BeginSlot();
        var slot4Applicable = reinstallApplicable || installApplicable;
        using (var _dSlot4 = ImRaii.Disabled(ActionsDisabled() || !slot4Applicable))
        {
            var slot4Accent = installSlotShown ? ShrinkUColors.Accent : ShrinkUColors.ReinstallButton;
            var slot4Clicked = DrawGlowActionButton($"##{(installSlotShown ? "install" : "reinstall")}-{mod}", FontAwesomeIcon.Download, slotWidth, slot4Accent, slot4Applicable && !ActionsDisabled());
            if (slot4Clicked && reinstallApplicable)
            {
                _running = true;
                ResetBothProgress();
                var progress = new Progress<(string, int, int)>(e => { _currentTexture = e.Item1; _backupIndex = e.Item2; _backupTotal = e.Item3; });
                _ = _backupService.ReinstallModFromLatestPmpAsync(mod, progress, CancellationToken.None)
                    .ContinueWith(t =>
                    {
                        var success = t.Status == TaskStatus.RanToCompletion && t.Result;
                        _uiThreadActions.Enqueue(() =>
                        {
                            SetStatus(success ? $"Reinstall completed for {mod}" : $"Reinstall failed for {mod}");
                            _disableActionsUntilUtc = DateTime.UtcNow.AddSeconds(2);
                            _needsUIRefresh = true;
                            ClearModCaches(mod);
                            RefreshModState(mod, "reinstall-completed-flat");
                        });
                        ResetBothProgress();
                        _uiThreadActions.Enqueue(() => { _running = false; });
                    }, TaskScheduler.Default);
            }
            else if (slot4Clicked && installApplicable)
            {
                _running = true;
                ResetBothProgress();
                var progress = new Progress<(string, int, int)>(e => { _currentTexture = e.Item1; _backupIndex = e.Item2; _backupTotal = e.Item3; });
                _ = _backupService.ReinstallModFromLatestPmpAsync(mod, progress, CancellationToken.None)
                    .ContinueWith(t =>
                    {
                        var success = t.Status == TaskStatus.RanToCompletion && t.Result;
                        _uiThreadActions.Enqueue(() =>
                        {
                            SetStatus(success ? $"Install completed for {mod}" : $"Install failed for {mod}");
                            _disableActionsUntilUtc = DateTime.UtcNow.AddSeconds(2);
                            _needsUIRefresh = true;
                            ClearModCaches(mod);
                        });
                        try
                        {
                            var am = _configService.Current.TextureProcessingMode == TextureProcessingMode.Automatic;
                            if (am)
                                _ = _conversionService.StartAutomaticConversionForModWithDelayAsync(mod, 2000);
                        }
                        catch (Exception ex) { _logger.LogError(ex, "StartAutomaticConversionForModWithDelayAsync failed for {mod}", mod); }
                        try { _modStateService.UpdateExternalChange(mod, null); }
                        catch (Exception ex) { _logger.LogError(ex, "Update external change after install failed for {mod}", mod); }
                        try { RefreshModState(mod, "orphan-install-flat"); }
                        catch (Exception ex) { _logger.LogError(ex, "RefreshModState after install failed for {mod}", mod); }
                        _ = Task.Run(async () =>
                        {
                            try
                            {
                                var orphans = await _backupService.FindOrphanedBackupsAsync().ConfigureAwait(false);
                                _uiThreadActions.Enqueue(() =>
                                {
                                    _orphaned = orphans ?? new List<ShrinkU.Services.TextureBackupService.OrphanBackupInfo>();
                                    _orphanRevision++;
                                    _needsUIRefresh = true;
                                    RequestUiRefresh("orphan-refresh-after-install");
                                });
                            }
                            catch (Exception ex) { _logger.LogError(ex, "FindOrphanedBackupsAsync after install failed for {mod}", mod); }
                        });
                        _ = _backupService.ComputeSavingsForModAsync(mod).ContinueWith(ps =>
                        {
                            if (ps.Status == TaskStatus.RanToCompletion)
                            {
                                try { _cachedPerModSavings[mod] = ps.Result; } catch { }
                                _uiThreadActions.Enqueue(() => { _perModSavingsRevision++; _footerTotalsDirty = true; _needsUIRefresh = true; });
                            }
                        }, TaskScheduler.Default);
                        _uiThreadActions.Enqueue(() => { _running = false; _needsUIRefresh = true; });
                    }, TaskScheduler.Default);
            }
        }
        if (ImGui.IsItemHovered(ImGuiHoveredFlags.AllowWhenDisabled))
            ShowTooltip(!slot4Applicable
                ? (installSlotShown ? "Install not applicable: no installable PMP backup found." : "Reinstall not applicable: only available for mods without convertible textures that hold a PMP backup.")
                : ActionsDisabled() ? "Processing in progress."
                : installSlotShown ? "Install mod from PMP backup if Penumbra removed it."
                : "Reinstall mod from PMP backup.");

        // Slot 5: Delete
        BeginSlot();
        using (var _dDelete = ImRaii.Disabled(ActionsDisabled() || !deleteApplicable))
        {
            if (DrawGlowActionButton($"##delete-icon-{mod}", FontAwesomeIcon.Trash, slotWidth, new Vector4(0.90f, 0.55f, 0.55f, 1f), deleteApplicable && !ActionsDisabled()))
            {
                if (deleteApplicable)
                {
                    if (ImGui.GetIO().KeyCtrl)
                        TryDeleteModEntryAndBackups(mod, "delete-entry-ctrl");
                    else
                        SetStatus("Hold CTRL while clicking delete to remove entry and backups.");
                }
            }
        }
        if (ImGui.IsItemHovered(ImGuiHoveredFlags.AllowWhenDisabled))
            ShowTooltip(!deleteApplicable
                ? "Delete not applicable: no backups exist for this mod."
                : ActionsDisabled() ? "Processing in progress."
                : "Hold CTRL and click to delete entry and backups.");

        var clickedInModCell = ImGui.IsMouseClicked(ImGuiMouseButton.Left) && hoveredModCell;
        if (modHeaderClicked || clickedInModCell)
            HandleModRowClickSelection(mod, disableCheckbox, visibleByMod);

    }
}
