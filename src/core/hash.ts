const TABLES = new Int32Array(8 * 256);
for (let i = 0; i < 256; i++) {
  let crc = i;
  for (let bit = 0; bit < 8; bit++) crc = (crc >>> 1) ^ (crc & 1 ? 0x82f63b78 : 0);
  TABLES[i] = crc;
}
for (let i = 256; i < TABLES.length; i++) {
  const previous = TABLES[i - 256]!;
  TABLES[i] = (previous >>> 8) ^ TABLES[previous & 255]!;
}

/** CRC-32C, eight bytes per step. Pass an earlier result as `seed` to continue it. */
export function crc32c(data: Uint8Array, seed = 0, length = data.length): number {
  let crc = ~seed, i = 0;
  for (const end = length - 7; i < end; i += 8) {
    const low = crc ^ (data[i]! | data[i + 1]! << 8 | data[i + 2]! << 16 | data[i + 3]! << 24);
    crc = TABLES[1792 + (low & 255)]! ^ TABLES[1536 + (low >>> 8 & 255)]! ^ TABLES[1280 + (low >>> 16 & 255)]! ^ TABLES[1024 + (low >>> 24)]! ^
      TABLES[768 + data[i + 4]!]! ^ TABLES[512 + data[i + 5]!]! ^ TABLES[256 + data[i + 6]!]! ^ TABLES[data[i + 7]!]!;
  }
  for (; i < length; i++) crc = (crc >>> 8) ^ TABLES[(crc ^ data[i]!) & 255]!;
  return ~crc >>> 0;
}
