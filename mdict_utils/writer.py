
import re
import string
import sqlite3
import struct
import os.path
import functools
import locale
import deflate
import datetime
import io
import zlib
from collections import OrderedDict
from html import escape
from multiprocessing import cpu_count, Pool
from tqdm import tqdm

from .base.writemdict import MDictWriter as MDictWriterBase, \
    _MdxRecordBlock as _MdxRecordBlockBase,  \
    _OffsetTableEntry as _OffsetTableEntryBase


MDICT_OBJ = {}

# Block-gzip source text: a .txt source may be a series of gzip members, each holding whole records and naming
# its own length in an 'MX' extra field (so the file is still a valid .gz). A record's pos is then
# (member offset << 32) + its offset inside the decompressed member. GZ_BLOCKS tells callers this packer reads them.
GZ_BLOCKS = 1
_GZ_SHIFT = 32
_GZ_CACHE = OrderedDict()   # (path, member offset) -> decompressed member; a few per process
_GZ_CACHE_MAX = 64
_GZ_KIND = {}


def is_gz_blocks(path):
    kind = _GZ_KIND.get(path)
    if kind is None:
        with open(path, 'rb') as f:
            head = f.read(16)
        kind = _GZ_KIND[path] = bool(len(head) == 16 and head[:2] == b'\x1f\x8b' and head[3] & 4
                                     and head[12:14] == b'MX')
    return kind


def _gz_member(f, off):
    """(decompressed bytes, offset of the next member) for the member at off; (None, off) at the end."""
    f.seek(off)
    head = f.read(20)
    if len(head) < 20:
        return None, off
    size = struct.unpack('<I', head[16:20])[0]
    return zlib.decompress(head + f.read(size - 20), 31), off + size


def _gz_cached(path, off):
    k = (path, off)
    data = _GZ_CACHE.get(k)
    if data is None:
        with open(path, 'rb') as f:
            data = _gz_member(f, off)[0]
        _GZ_CACHE[k] = data
        if len(_GZ_CACHE) > _GZ_CACHE_MAX:
            _GZ_CACHE.popitem(last=False)
    else:
        _GZ_CACHE.move_to_end(k)
    return data


def get_record_null(mdict_file, key, pos, size, encoding, is_mdd):
    """
    Read the record content for a given mdict file.
    This function opens and closes file/DB handles on each call to avoid
    leaking file descriptors when processing many files.
    """
    if is_mdd:
        if mdict_file.endswith('.db'):
            conn = sqlite3.connect(mdict_file)
            try:
                c = conn.execute('SELECT file FROM mdd WHERE rowid=?', (pos,))
                row = c.fetchone()
                return row[0] if row is not None else b''
            finally:
                conn.close()
        else:
            with open(mdict_file, 'rb') as f:
                return f.read()
    else:
        if mdict_file.endswith('.db'):
            conn = sqlite3.connect(mdict_file)
            try:
                c = conn.execute('SELECT paraphrase FROM mdx WHERE rowid=?', (pos,))
                for row in c.fetchall():    # multi entry
                    record_null = (row[0] + '\0').encode(encoding)
                    if len(record_null) == size:
                        return record_null
            finally:
                conn.close()
        else:
            assert size > 1, key
            if is_gz_blocks(mdict_file):
                off, intra = divmod(pos, 1 << _GZ_SHIFT)
                return _gz_cached(mdict_file, off)[intra:intra + size - 1] + b'\0'
            with open(mdict_file, 'rb') as f:
                f.seek(pos)
                record_null = f.read(size - 1)
                return record_null + b'\0'
    return b''


class _OffsetTableEntry(_OffsetTableEntryBase):
    def __init__(self, key0, key, key_null, key_len, offset,
                 record_pos, record_null, record_size, encoding, is_mdd):
        super(_OffsetTableEntry, self).__init__(
            key, key_null, key_len, offset, record_null)
        self.key0 = key0
        self.record_pos = record_pos
        self.record_size = record_size
        self.encoding = encoding
        self.is_mdd = is_mdd

    def get_record_null(self):
        return get_record_null(
            self.record_null, self.key0,
            self.record_pos, self.record_size, self.encoding, self.is_mdd)


class _MdxRecordBlock(_MdxRecordBlockBase):
    def __init__(self, offset_table, compression_type, version):
        self._offset_table = offset_table
        self._compression_type = compression_type
        self._version = version

    def prepare(self):
        super(_MdxRecordBlock, self).__init__(
            self._offset_table, self._compression_type, self._version)

    def clean(self):
        if self._comp_data:
            self._comp_data = None

    @staticmethod
    def _block_entry(t, version):
        return t.get_record_null()

    @staticmethod
    def _len_block_entry(t):
        return t.record_size

def _compress_record_block(args):
    """
    Worker-safe function.
    """
    offset_table, compression_type, version = args

    block = _MdxRecordBlock(offset_table, compression_type, version)
    block.prepare()

    return (
        block.get_block(),
        block.get_index_entry(),
        len(block.get_block()),
        len(block._offset_table),
    )

class MDictWriter(MDictWriterBase):
    def __init__(self, d, title, description,
                 key_size=32768, record_size=65536,
                 encrypt_index=False,
                 encoding="utf8",
                 compression_type=2,
                 version="2.0",
                 encrypt_key=None,
                 register_by=None,
                 user_email=None,
                 user_device_id=None,
                 is_mdd=False):
        self._key_block_size = key_size
        self._record_block_size = record_size
        # disable encrypt
        super(MDictWriter, self).__init__(
            d, title, description,
            block_size=record_size, encrypt_index=False,
            encoding=encoding, compression_type=compression_type, version=version,
            encrypt_key=None, register_by=None,
            user_email=None, user_device_id=None, is_mdd=is_mdd
        )

    def _build_offset_table(self, items):
        """One key own multi entry, so d is list"""
        def mdict_cmp(item1, item2):
            # sort following mdict standard
            key1 = item1['key'].lower()
            key2 = item2['key'].lower()
            if not self._is_mdd:
                key1 = regex_strip.sub('', key1)
                key2 = regex_strip.sub('', key2)
            # locale key
            key1 = locale.strxfrm(key1)
            key2 = locale.strxfrm(key2)
            if key1 > key2:
                return 1
            elif key1 < key2:
                return -1
            # reverse
            if len(key1) > len(key2):
                return -1
            elif len(key1) < len(key2):
                return 1
            key1 = key1.rstrip(string.punctuation)
            key2 = key2.rstrip(string.punctuation)
            if key1 > key2:
                return -1
            elif key1 < key2:
                return 1
            return 0

        pattern = '[%s ]+' % string.punctuation
        regex_strip = re.compile(pattern)

        items.sort(key=functools.cmp_to_key(mdict_cmp))

        self._offset_table = []
        offset = 0
        for record in items:
            key = record['key']
            key_enc = key.encode(self._python_encoding)
            key_null = (key + "\0").encode(self._python_encoding)
            key_len = len(key_enc) // self._encoding_length

            self._offset_table.append(_OffsetTableEntry(
                key0=record['key'],
                key=key_enc,
                key_null=key_null,
                key_len=key_len,
                record_null=record['path'],
                record_size=record['size'],
                record_pos=record['pos'],
                offset=offset,
                encoding=self._python_encoding,
                is_mdd=self._is_mdd,
            ))
            offset += record['size']
        self._total_record_len = offset

    def _build_key_blocks(self):
        # Sets self._key_blocks to a list of _MdxKeyBlocks.
        self._block_size = self._key_block_size
        super(MDictWriter, self)._build_key_blocks()
        self._block_size = self._record_block_size

    def _build_record_blocks(self):
        self._record_blocks = self._split_blocks(_MdxRecordBlock)

    def _build_recordb_index(self):
        pass

    def _write_record_sect(self, outfile, callback=None):
        # outfile: a file-like object, opened in binary mode.
        if self._version == "2.0":
            record_format = b">QQQQ"
            index_format = b">QQ"
        else:
            record_format = b">LLLL"
            index_format = b">LL"

        record_pos = outfile.tell()

        # Placeholder header
        outfile.write(struct.pack(record_format, 0, 0, 0, 0))
        outfile.write((struct.pack(index_format, 0, 0)) * len(self._record_blocks))

        # Every logical core: packing is CPU-bound compression (zlib level 12 above all), usually left to run
        # unattended. MDICT_WORKERS sets another count, e.g. to keep the machine responsive during a pack.
        workers = int(os.environ.get('MDICT_WORKERS') or 0) or os.cpu_count() or 1
        tasks = (
            (b._offset_table, self._compression_type, self._version)
            for b in self._record_blocks
        )

        recordblocks_total_size = 0
        recordb_index = []
        to_write = []
        i = 0

        with Pool(processes=workers) as pool:
            for comp_block, index_entry, comp_size, n_entries in pool.imap(
                _compress_record_block, tasks, chunksize=1
            ):
                i += 1
                recordb_index.append(index_entry)
                recordblocks_total_size += comp_size
                to_write.append(comp_block)
                if i >= 200:
                    outfile.write(b''.join(to_write))
                    to_write.clear() 
                    i = 0
                callback and callback(n_entries)
            outfile.write(b''.join(to_write))

        end_pos = outfile.tell()
        self._recordb_index = b"".join(recordb_index)
        self._recordb_index_size = len(self._recordb_index)

        # Patch header
        outfile.seek(record_pos)
        outfile.write(struct.pack(
            record_format,
            len(self._record_blocks),
            self._num_entries,
            self._recordb_index_size,
            recordblocks_total_size,
        ))
        outfile.write(self._recordb_index)
        outfile.seek(end_pos)

    def write(self, outfile, callback=None):
        self._write_header(outfile)
        self._write_key_sect(outfile)
        self._write_record_sect(outfile, callback=callback)

    def _write_header(self, f):
        # disable encrypt
        encrypted = "No"
        register_by_str = ""
        # regcode = ""

        if not self._is_mdd:
            header_string = (
                """<Dictionary """
                """GeneratedByEngineVersion="{version}" """
                """RequiredEngineVersion="{version}" """
                """Encrypted="{encrypted}" """
                """Encoding="{encoding}" """
                """Format="Html" """
                """Stripkey="Yes" """
                """CreationDate="{date.year}-{date.month}-{date.day}" """
                """Compact="Yes" """
                """Compat="Yes" """
                """KeyCaseSensitive="No" """
                """Description="{description}" """
                """Title="{title}" """
                """DataSourceFormat="106" """
                """StyleSheet="" """
                """Left2Right="Yes" """
                """RegisterBy="{register_by_str}" """
                # """RegCode="{regcode}" """
                """/>\r\n\x00"""
            ).format(
                version=self._version,
                encrypted=encrypted,
                encoding=self._encoding,
                date=datetime.date.today(),
                description=escape(self._description, quote=True),
                title=escape(self._title, quote=True),
                register_by_str=register_by_str,
                # regcode=regcode,
            ).encode("utf_16_le")
        else:
            header_string = (
                """<Library_Data """
                """GeneratedByEngineVersion="{version}" """
                """RequiredEngineVersion="{version}" """
                """Encrypted="{encrypted}" """
                """Encoding="" """
                """Format="" """
                """CreationDate="{date.year}-{date.month}-{date.day}" """
                # """Compact="No" """
                # """Compat="No" """
                """KeyCaseSensitive="No" """
                """Stripkey="No" """
                """Description="{description}" """
                """Title="{title}" """
                # """DataSourceFormat="106" """
                # """StyleSheet="" """
                """RegisterBy="{register_by_str}" """
                # """RegCode="{regcode}" """
                """/>\r\n\x00"""
            ).format(
                version=self._version,
                encrypted=encrypted,
                date=datetime.date.today(),
                description=escape(self._description, quote=True),
                title=escape(self._title, quote=True),
                register_by_str=register_by_str,
                # regcode=regcode
            ).encode("utf_16_le")
        f.write(struct.pack(b">L", len(header_string)))
        f.write(header_string)
        f.write(struct.pack(b"<L", deflate.adler32(header_string) & 0xffffffff))


def pack(target, dictionary, title='', description='',
         key_size=32768, record_size=65536, encoding='UTF-8', is_mdd=False):
    def callback(value):
        bar.update(value)

    writer = MDictWriter(
        dictionary, title=title, description=description,
        key_size=key_size, record_size=record_size,
        encoding=encoding, is_mdd=is_mdd,
    )
    bar = tqdm(total=len(writer._offset_table), unit='rec')
    outfile = open(target, "wb")
    writer.write(outfile, callback=callback)
    outfile.close()
    bar.close()


def txt2db(source, encoding='UTF-8', zip=False, callback=None):
    db_name = source + '.db'
    conn = sqlite3.connect(db_name)
    c = conn.cursor()
    c.execute('DROP TABLE IF EXISTS mdx')
    if zip:
        c.execute('CREATE TABLE mdx (entry TEXT NOT NULL, paraphrase GLOB NOT NULL)')
    else:
        c.execute('CREATE TABLE mdx (entry TEXT NOT NULL, paraphrase TEXT NOT NULL)')
    max_batch = 1024 * 10
    sources = []
    if os.path.isfile(source):
        sources.append(source)
    else:
        sources.extend([os.path.join(source, f) for f in os.listdir(source) if f.endswith('.txt')])
    for source in sources:
        with open(source, 'rt', encoding=encoding) as f:
            count = 0
            entries = []
            key = None
            content = []
            count = 0
            for line in f:
                count += 1
                line = line.strip()
                if not line:
                    continue
                if line == '</>':
                    if not key or not content:
                        raise ValueError('Error at line %s' % count)
                    content = ''.join(content)
                    if zip:
                        content = deflate.zlib_compress(content.decode(encoding))
                    entries.append((key, content))
                    if count > max_batch:
                        c.executemany('INSERT INTO mdx VALUES (?,?)', entries)
                        conn.commit()
                        count = 0
                        entries = []
                    key = None
                    content = []
                    callback and callback(1)
                elif not key:
                    key = line
                    count += 1
                else:
                    content.append(line)
            if entries:
                c.executemany('INSERT INTO mdx VALUES (?,?)', entries)
                conn.commit()
        c.execute('CREATE INDEX entry_index ON mdx (entry)')
        conn.close()


def db2txt(source, encoding='UTF-8', zip=False, callback=None):
    mdx_txt = source + '.txt'
    with open(mdx_txt, 'wt', encoding=encoding) as f:
        sql = 'SELECT entry, paraphrase FROM mdx'
        with sqlite3.connect(source) as conn:
            cur = conn.execute(sql)
            for c in cur:
                f.write(c[0] + '\r\n')
                if zip:
                    value = deflate.zlib_decompress(c[1]).decode(encoding)
                else:
                    value = c[1]
                f.write(value + '\r\n')
                f.write('</>\r\n')
                callback and callback(1)


def pack_mdx_db(source, encoding='UTF-8', callback=None):
    dictionary = []
    sql = 'SELECT entry, paraphrase, rowid FROM mdx'
    with sqlite3.connect(source) as conn:
        cur = conn.execute(sql)
        for c in cur:
            dictionary.append({
                'key': c[0],
                'pos': c[2],
                'path': source,
                'size': len((c[1] + '\0').encode(encoding)),
            })
            callback and callback(1)
    return dictionary


def pack_mdd_db(source, callback=None):
    dictionary = []
    sql = 'SELECT entry, LENGTH(file), rowid FROM mdd'
    with sqlite3.connect(source) as conn:
        cur = conn.execute(sql)
        for c in cur:
            dictionary.append({
                'key': c[0],
                'pos': c[2],
                'path': source,
                'size': c[1],
            })
            callback and callback(1)
    return dictionary


def _scan_mdx_lines(f, source, base, count, dictionary, encoding, null_length, callback, keys):
    """Index the records of one text stream; each pos is base + the offset in f. Returns the line count."""
    key = None
    pos = 0
    offset = 0
    line = f.readline()
    while line:
        count += 1
        line = line.strip()
        if not line:
            if not key:
                raise ValueError('Error at line %s: %s' % (count, source))
            line = f.readline()
            continue
        if line == b'</>':
            if not key or offset == pos:
                raise ValueError('Error at line %s: %s' % (count, source))
            # calculate content length including \r\n.
            # readline will filter \r\n
            size = offset - pos + null_length
            key = key.decode(encoding)
            if not keys or key in keys:
                dictionary.append({
                    'key': key,
                    'pos': base + pos,
                    'path': source,
                    'size': size,
                })
            key = None
            callback and callback(1)
        elif not key:
            key = line
            pos = f.tell()
        else:
            offset = f.tell()

        line = f.readline()
    return count


def pack_mdx_txt(source, encoding='UTF-8', callback=None, keys=None):
    """return LIST data."""
    dictionary = []
    sources = []
    null_length = len('\0'.encode(encoding))
    if os.path.isfile(source):
        sources.append(source)
    else:
        sources.extend([os.path.join(source, f) for f in os.listdir(source) if f.endswith('.txt')])
    for source in sources:
        if is_gz_blocks(source):
            with open(source, 'rb') as gz:
                off, count = 0, 0
                while True:
                    data, nxt = _gz_member(gz, off)
                    if data is None:
                        break
                    count = _scan_mdx_lines(io.BytesIO(data), source, off << _GZ_SHIFT, count, dictionary,
                                            encoding, null_length, callback, keys)
                    off = nxt
        else:
            with open(source, 'rb') as f:
                _scan_mdx_lines(f, source, 0, 0, dictionary, encoding, null_length, callback, keys)
    return dictionary


def pack_mdx_txt2(source, encoding='UTF-8'):
    """return DICT data. entry is key"""
    dictionary = {}
    sources = []
    if os.path.isfile(source):
        sources.append(source)
    else:
        sources.extend([os.path.join(source, f) for f in os.listdir(source) if f.endswith('.txt')])
    for source in sources:
        with open(source, 'rt', encoding=encoding) as f:
            key = None
            count = 0
            content = ''
            line = f.readline()
            while line:
                count += 1
                line = line.strip()
                if not line:
                    line = f.readline()
                    continue
                if line == '</>':
                    if not key:
                        raise ValueError('Error at line %s: %s' % (count, key))
                    dictionary[key] = content
                    key = None
                    content = ''
                elif not key:
                    key = line
                else:
                    content += line
                line = f.readline()
    return dictionary


def pack_mdd_file(source, callback=None):
    dictionary = []
    source = os.path.abspath(source)
    if os.path.isfile(source):
        size = os.path.getsize(source)
        key = '\\' + os.path.basename(source)
        if os.sep != '\\':
            key = key.replace(os.sep, '\\')
        dictionary.append({
            'key': key,
            'pos': 0,
            'path': source,
            'size': size,
        })
    else:
        relpath = source
        for root, dirs, files in os.walk(source):
            for f in files:
                fpath = os.path.join(root, f)
                size = os.path.getsize(fpath)
                key = '\\' + os.path.relpath(fpath, relpath)
                if os.sep != '\\':
                    key = key.replace(os.sep, '\\')
                dictionary.append({
                    'key': key,
                    'pos': 0,
                    'path': fpath,
                    'size': size,
                })
                callback and callback(1)
    return dictionary
