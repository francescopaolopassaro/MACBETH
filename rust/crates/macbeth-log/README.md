# macbeth-log

Append-only segmented log for MACBETH, written in Rust with the standard library only. Records use the same frame as the .NET `Macbeth.Storage.Log`, so a segment written by one can be read by the other.

- Offsets are assigned by the log and never reused.
- Recovery on open: frames are validated by CRC-32C; a torn tail is truncated.
- Works the same on Linux and Windows (plain files, no OS-specific code).

MIT licensed. Part of [MACBETH](https://github.com/fpassaro/MACBETH).
