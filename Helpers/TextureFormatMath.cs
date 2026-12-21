using System;

namespace ShrinkU.Helpers;

/// <summary>
/// Dependency-free parsing and VRAM math for FFXIV .tex and standard .dds texture headers.
/// Pure functions - no IO, no logging, no Dalamud references, so unit tests can link this file directly.
/// </summary>
public static class TextureFormatMath
{
    public enum CompressionClass
    {
        Unknown = 0,
        Uncompressed = 1,
        LegacyCompressed = 2,
        OptimalCompressed = 3,
    }

    public enum FormatKind
    {
        Unparseable = 0,
        Uncompressed = 1,
        BlockCompressed = 2,
    }

    public readonly record struct FormatInfo(string Name, CompressionClass Class, FormatKind Kind, int BytesPerUnit);

    public readonly record struct HeaderInfo(FormatInfo Format, int Width, int Height, int MipCount)
    {
        public bool IsValid => Format.Kind != FormatKind.Unparseable && Width > 0 && Height > 0;
    }

    /// <summary>Parses a Lumina-format .tex header (needs at least 20 bytes).</summary>
    public static HeaderInfo ParseTexHeader(ReadOnlySpan<byte> h)
    {
        var invalid = new HeaderInfo(new FormatInfo("Unknown", CompressionClass.Unknown, FormatKind.Unparseable, 0), 0, 0, 0);
        if (h.Length < 20)
            return invalid;

        var formatValue = System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(h.Slice(4, 4));
        var width = System.Buffers.Binary.BinaryPrimitives.ReadUInt16LittleEndian(h.Slice(8, 2));
        var height = System.Buffers.Binary.BinaryPrimitives.ReadUInt16LittleEndian(h.Slice(10, 2));
        var mipCount = h[14] & 0x7F;
        return new HeaderInfo(ClassifyTexFormat(formatValue), width, height, mipCount);
    }

    /// <summary>Parses a standard DDS header including the DX10 extension.</summary>
    public static HeaderInfo ParseDdsHeader(ReadOnlySpan<byte> h)
    {
        var invalid = new HeaderInfo(new FormatInfo("Unknown", CompressionClass.Unknown, FormatKind.Unparseable, 0), 0, 0, 0);
        if (h.Length < 96)
            return invalid;
        if (h[0] != (byte)'D' || h[1] != (byte)'D' || h[2] != (byte)'S' || h[3] != (byte)' ')
            return invalid;

        int height = (int)System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(h.Slice(12, 4));
        int width = (int)System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(h.Slice(16, 4));
        int mipCount = (int)System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(h.Slice(28, 4));
        var fourCC = System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(h.Slice(84, 4));
        var rgbBitCount = (int)System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(h.Slice(88, 4));

        const uint fourccDxt1 = 0x31545844;
        const uint fourccDxt3 = 0x33545844;
        const uint fourccDxt5 = 0x35545844;
        const uint fourccAti1 = 0x31495441;
        const uint fourccAti2 = 0x32495441;
        const uint fourccBc4u = 0x55344342;
        const uint fourccBc5u = 0x55354342;
        const uint fourccDx10 = 0x30315844;

        if (fourCC == fourccDx10 && h.Length >= 132)
        {
            var dxgi = System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(h.Slice(128, 4));
            return new HeaderInfo(ClassifyDxgiFormat(dxgi), width, height, Math.Max(1, mipCount));
        }

        FormatInfo fmt = fourCC switch
        {
            fourccDxt1 => new FormatInfo("BC1", CompressionClass.LegacyCompressed, FormatKind.BlockCompressed, 8),
            fourccDxt3 => new FormatInfo("BC2", CompressionClass.LegacyCompressed, FormatKind.BlockCompressed, 16),
            fourccDxt5 => new FormatInfo("BC3", CompressionClass.LegacyCompressed, FormatKind.BlockCompressed, 16),
            fourccAti1 or fourccBc4u => new FormatInfo("BC4", CompressionClass.OptimalCompressed, FormatKind.BlockCompressed, 8),
            fourccAti2 or fourccBc5u => new FormatInfo("BC5", CompressionClass.OptimalCompressed, FormatKind.BlockCompressed, 16),
            _ when rgbBitCount == 32 => new FormatInfo("RGBA8", CompressionClass.Uncompressed, FormatKind.Uncompressed, 4),
            _ when rgbBitCount == 24 => new FormatInfo("RGB8", CompressionClass.Uncompressed, FormatKind.Uncompressed, 3),
            _ when rgbBitCount == 16 => new FormatInfo("RGB5", CompressionClass.Uncompressed, FormatKind.Uncompressed, 2),
            _ when rgbBitCount == 8 => new FormatInfo("L8", CompressionClass.Uncompressed, FormatKind.Uncompressed, 1),
            _ => new FormatInfo("Unknown", CompressionClass.Unknown, FormatKind.Unparseable, 0),
        };
        return new HeaderInfo(fmt, width, height, Math.Max(1, mipCount));
    }

    /// <summary>Computes GPU memory in bytes across the given mip chain.</summary>
    public static long ComputeVramBytes(FormatInfo format, int width, int height, int mipCount)
    {
        if (format.Kind == FormatKind.Unparseable)
            return 0;
        if (mipCount <= 0)
            mipCount = 1;
        long total = 0;
        for (int level = 0; level < mipCount; level++)
        {
            var w = Math.Max(1, width >> level);
            var h = Math.Max(1, height >> level);
            total += LevelBytes(format, w, h);
        }
        return total;
    }

    /// <summary>
    /// Projects post-conversion memory. Only uncompressed textures change: conversion targets
    /// BC7 with a full mip chain (mipMaps: true). Everything else keeps its current footprint.
    /// </summary>
    public static long ComputeProjectedBytes(FormatInfo format, int width, int height, int mipCount)
    {
        if (format.Class != CompressionClass.Uncompressed)
            return ComputeVramBytes(format, width, height, mipCount);

        var bc7 = new FormatInfo("BC7", CompressionClass.OptimalCompressed, FormatKind.BlockCompressed, 16);
        var fullChain = Math.Min(13, 1 + (int)Math.Floor(Math.Log2(Math.Max(1, Math.Max(width, height)))));
        long total = 0;
        for (int level = 0; level < fullChain; level++)
        {
            var w = Math.Max(1, width >> level);
            var h = Math.Max(1, height >> level);
            total += LevelBytes(bc7, w, h);
        }
        return total;
    }

    /// <summary>
    /// Reconstructs the uncompressed VRAM footprint of a texture that is already compressed.
    /// Conversion preserves dimensions and mip count, so the original chain shape is known;
    /// the original pixel format is not - 32bpp RGBA8 is assumed, the dominant source format
    /// for mod textures. Exact for 32bpp sources, an upper-bound estimate otherwise.
    /// </summary>
    public static long ComputeReconstructedUncompressedBytes(int width, int height, int mipCount)
    {
        var rgba8 = new FormatInfo("RGBA8", CompressionClass.Uncompressed, FormatKind.Uncompressed, 4);
        return ComputeVramBytes(rgba8, width, height, mipCount);
    }

    /// <summary>Mip count of a full chain for the given dimensions (capped at 13 like the game).</summary>
    public static int FullMipChainCount(int width, int height)
    {
        return Math.Min(13, 1 + (int)Math.Floor(Math.Log2(Math.Max(1, Math.Max(width, height)))));
    }

    private static long LevelBytes(FormatInfo format, int w, int h)
    {
        if (format.Kind == FormatKind.BlockCompressed)
        {
            var blocksW = (w + 3) / 4;
            var blocksH = (h + 3) / 4;
            return (long)blocksW * blocksH * format.BytesPerUnit;
        }
        return (long)w * h * format.BytesPerUnit;
    }

    private static FormatInfo ClassifyTexFormat(uint value)
    {
        // Values per Lumina TexFile.TextureFormat
        return value switch
        {
            0x3420 => new FormatInfo("BC1", CompressionClass.LegacyCompressed, FormatKind.BlockCompressed, 8),
            0x3430 => new FormatInfo("BC2", CompressionClass.LegacyCompressed, FormatKind.BlockCompressed, 16),
            0x3431 => new FormatInfo("BC3", CompressionClass.LegacyCompressed, FormatKind.BlockCompressed, 16),
            0x6120 => new FormatInfo("BC4", CompressionClass.OptimalCompressed, FormatKind.BlockCompressed, 8),
            0x6230 => new FormatInfo("BC5", CompressionClass.OptimalCompressed, FormatKind.BlockCompressed, 16),
            0x6330 => new FormatInfo("BC6H", CompressionClass.OptimalCompressed, FormatKind.BlockCompressed, 16),
            0x6432 => new FormatInfo("BC7", CompressionClass.OptimalCompressed, FormatKind.BlockCompressed, 16),
            0x1450 => new FormatInfo("BGRA8", CompressionClass.Uncompressed, FormatKind.Uncompressed, 4),
            0x1451 => new FormatInfo("BGRX8", CompressionClass.Uncompressed, FormatKind.Uncompressed, 4),
            0x1130 => new FormatInfo("L8", CompressionClass.Uncompressed, FormatKind.Uncompressed, 1),
            0x1131 => new FormatInfo("A8", CompressionClass.Uncompressed, FormatKind.Uncompressed, 1),
            0x1440 => new FormatInfo("B4G4R4A4", CompressionClass.Uncompressed, FormatKind.Uncompressed, 2),
            0x1441 => new FormatInfo("B5G5R5A1", CompressionClass.Uncompressed, FormatKind.Uncompressed, 2),
            0x2150 => new FormatInfo("R32F", CompressionClass.Uncompressed, FormatKind.Uncompressed, 4),
            0x2250 => new FormatInfo("R16G16F", CompressionClass.Uncompressed, FormatKind.Uncompressed, 4),
            0x2260 => new FormatInfo("R32G32F", CompressionClass.Uncompressed, FormatKind.Uncompressed, 8),
            0x2460 => new FormatInfo("R16G16B16A16F", CompressionClass.Uncompressed, FormatKind.Uncompressed, 8),
            0x2470 => new FormatInfo("R32G32B32A32F", CompressionClass.Uncompressed, FormatKind.Uncompressed, 16),
            0x4140 => new FormatInfo("D16", CompressionClass.Unknown, FormatKind.Unparseable, 0),
            0x4250 => new FormatInfo("D24S8", CompressionClass.Unknown, FormatKind.Unparseable, 0),
            _ => new FormatInfo($"0x{value:X}", CompressionClass.Unknown, FormatKind.Unparseable, 0),
        };
    }

    private static FormatInfo ClassifyDxgiFormat(uint dxgi)
    {
        return dxgi switch
        {
            71 or 72 => new FormatInfo("BC1", CompressionClass.LegacyCompressed, FormatKind.BlockCompressed, 8),
            74 or 75 => new FormatInfo("BC2", CompressionClass.LegacyCompressed, FormatKind.BlockCompressed, 16),
            77 or 78 => new FormatInfo("BC3", CompressionClass.LegacyCompressed, FormatKind.BlockCompressed, 16),
            80 or 81 => new FormatInfo("BC4", CompressionClass.OptimalCompressed, FormatKind.BlockCompressed, 8),
            83 or 84 => new FormatInfo("BC5", CompressionClass.OptimalCompressed, FormatKind.BlockCompressed, 16),
            95 or 96 => new FormatInfo("BC6H", CompressionClass.OptimalCompressed, FormatKind.BlockCompressed, 16),
            98 or 99 => new FormatInfo("BC7", CompressionClass.OptimalCompressed, FormatKind.BlockCompressed, 16),
            28 or 29 => new FormatInfo("RGBA8", CompressionClass.Uncompressed, FormatKind.Uncompressed, 4),
            87 or 88 or 90 or 91 => new FormatInfo("BGRA8", CompressionClass.Uncompressed, FormatKind.Uncompressed, 4),
            10 => new FormatInfo("R16G16B16A16F", CompressionClass.Uncompressed, FormatKind.Uncompressed, 8),
            2 => new FormatInfo("R32G32B32A32F", CompressionClass.Uncompressed, FormatKind.Uncompressed, 16),
            61 or 62 => new FormatInfo("R8", CompressionClass.Uncompressed, FormatKind.Uncompressed, 1),
            _ => new FormatInfo($"DXGI{dxgi}", CompressionClass.Unknown, FormatKind.Unparseable, 0),
        };
    }
}
