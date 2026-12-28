[assembly: System.Runtime.CompilerServices.InternalsVisibleTo("Macbeth.Storage.Tests")]

namespace Macbeth.Storage.Log;

/// <summary>
/// CRC-32C (Castagnoli, reflected polynomial 0x82F63B78), used to validate every record frame.
/// Implemented locally because the System.IO.Hashing package does not provide CRC-32C.
/// </summary>
internal static class Crc32C
{
    private const uint Polynomial = 0x82F63B78u;

    private static readonly uint[] Table = BuildTable();

    /// <summary>Computes the CRC-32C of <paramref name="data"/>. Check value for "123456789" is 0xE3069283.</summary>
    public static uint HashToUInt32(ReadOnlySpan<byte> data)
    {
        var crc = 0xFFFFFFFFu;
        foreach (var b in data)
        {
            crc = Table[(crc ^ b) & 0xFF] ^ (crc >> 8);
        }

        return ~crc;
    }

    private static uint[] BuildTable()
    {
        var table = new uint[256];
        for (uint i = 0; i < table.Length; i++)
        {
            var c = i;
            for (var k = 0; k < 8; k++)
            {
                c = (c & 1) != 0 ? (c >> 1) ^ Polynomial : c >> 1;
            }

            table[i] = c;
        }

        return table;
    }
}

