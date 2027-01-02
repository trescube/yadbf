const assert = require('assert');
const YADBF = require('..');

// Build a small dBASE III file in memory. YADBF is the reader, not a writer.
const names = ['Ada', 'Grace'];
const width = 8;
const header = Buffer.alloc(32);
header[0] = 0x03; // dBASE III without a memo file
header.set([124, 1, 15], 1); // 2024-01-15 (year since 1900, month, day)
header.writeUInt32LE(names.length, 4);
header.writeUInt16LE(32 + 32 + 1, 8); // header, one field descriptor, terminator
header.writeUInt16LE(1 + width, 10); // deletion flag and field, in bytes

const field = Buffer.alloc(32);
field.write('NAME', 0, 'ascii');
field.write('C', 11, 'ascii'); // character field
field[16] = width;

// A space marks an active record. Pad each ASCII name to the field width.
const rows = names.map(name => Buffer.from(' ' + name.padEnd(width), 'ascii'));
const dbf = Buffer.concat([header, field, Buffer.from([0x0D]), ...rows, Buffer.from([0x1A])]);

const reader = new YADBF();
const result = [];
reader.on('data', record => result.push(record.NAME));
reader.on('end', () => {
  assert.deepStrictEqual(result, names);
  console.log(result);
});
reader.end(dbf);
