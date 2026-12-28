_WS = b' \t\r\n\v\f'
_BLOCK = 65536
_LANES = int.from_bytes(b'\x01' * (_BLOCK + 2), 'little')


def _pattern(value):
    digits = str(abs(value)).encode()
    width = len(digits)
    # Bit 0 marks a possible prefix. Other bits test selected digits and the end.
    table = bytearray(256)
    prefix = b'-0' if value < 0 else b'+0' + _WS
    if value == 0:
        prefix += b'-'
    for c in prefix:
        table[c] = 1
    offsets = []
    for i in range(min(width, 5)):
        flag = i+1
        table[digits[i]] |= 1 << flag
        offsets.append(8*(i+1)+flag)
    if width > 5:
        table[digits[-1]] |= 64
        offsets.append(8*width+6)
    for c in _WS:
        table[c] |= 128
    offsets.append(8*(width+1)+7)
    return bytes(table), offsets, width


def _scalar(data, key):
    tokens = data.split()
    for i, token in enumerate(tokens):
        if int(token) == key:
            return i
    return -len(tokens) - 1


def _block(data, key, pattern):
    # A miss encodes the number of tokens as -count - 1.
    table, offsets, width = pattern
    if len(data) < width:
        return -len(data.split())-1
    if len(data) < 256 or len(data) > _BLOCK:
        return _scalar(data, key)
    padded = b' ' + data + b' '
    raw = int.from_bytes(padded.translate(table), 'little')
    hits = raw & _LANES
    for shift in offsets:
        hits &= raw >> shift
        if not hits:
            # Count nonspace-to-space transitions, ignoring the first sentinel.
            spaces = (raw >> 7) & _LANES
            ends = (spaces & ~(spaces << 8)) >> 8
            return -1 - len(ends.to_bytes(len(data)+1, 'little').translate(None,b'\0'))
    for _ in range(8):
        bit = hits & -hits
        pos = (bit.bit_length()-1) >> 3
        end = pos + 1 + width
        while padded[pos] > 32:
            pos -= 1
        if int(padded[pos+1:end]) == key:
            return len(padded[:pos].split())
        hits ^= bit
        if not hits:
            return -len(data.split())-1
    return _scalar(data, key)


def _cut(f, pos, end):
    f.seek(pos-1)
    if f.read(1).isspace():
        return pos
    while pos < end:
        chunk = f.read(min(end-pos, 1024))
        if not chunk:
            break
        for byte in chunk:
            pos += 1
            if byte == 32 or 9 <= byte <= 13:
                return pos
    return end


def _scan(path, lo, hi, key, pattern, slot, results):
    with open(path, 'rb') as f:
        count = 0
        while lo < hi:
            if slot and any(x >= 0 for x in results[:slot]):
                return
            end = min(lo + _BLOCK - 64, hi)
            if end < hi:
                end = _cut(f, end, hi)
            f.seek(lo)
            data = f.read(end-lo)
            index = _block(data, key, pattern)
            if index >= 0:
                results[slot] = count + index
                return
            count += -index-1
            lo = end
        results[slot] = -count-1


def _thread_scan(errors, args):
    try:
        _scan(*args)
    except Exception as exc:
        errors.append(exc)


def _run(path, cuts, key, pattern, processes):
    count = len(cuts)-1
    if processes:
        ctx = multiprocessing.get_context('fork')
        hits = ctx.RawArray('i', [-1]*count)
        launch = ctx.Process
    else:
        hits = [-1]*count
        launch = threading.Thread
    errors = []
    workers = []
    try:
        for i in range(1,count):
            args = path, cuts[i], cuts[i+1], key, pattern, i, hits
            if processes:
                child = launch(target=_scan, args=args)
            else:
                child = launch(target=_thread_scan, args=(errors, args))
            child.start()
            workers.append(child)
        _scan(path, cuts[0], cuts[1], key, pattern, 0, hits)
    finally:
        for child in workers:
            child.join()
    if errors:
        raise errors[0]
    if processes and any(p.exitcode for p in workers):
        raise RuntimeError('Search worker failed')
    offset = 0
    for hit in hits:
        if hit >= 0:
            return offset + hit
        offset += -hit-1
    return -offset-1


def MAIN(input_file_path):
    with open(input_file_path, 'rb') as f:
        key = int(f.readline())
        start = f.tell()
        end = f.seek(0, 2)
        if start == end:
            return -1
        pattern = _pattern(key)
        size = end-start
        prefix = end if size <= 1048576 else _cut(f, start+8192, end)
        mid = _cut(f, (start+prefix+1)//2, prefix)
        if mid == prefix:
            mid = _cut(f, start + 1, prefix)
        cuts = [start, mid, prefix] if mid < prefix else [start, prefix]
        found = _run(input_file_path, cuts, key, pattern, False)
        if found >= 0:
            return found
        if prefix < end:
            offset = -found-1
            size = end-prefix
            count = min(12, multiprocessing.cpu_count(), max(2,(size+999999)//1000000))
            cuts = [prefix]
            for i in range(1, count):
                pos = _cut(f, prefix + size*i//count, end)
                if cuts[-1] < pos < end:
                    cuts.append(pos)
            cuts.append(end)
            use_fork = multiprocessing.get_start_method() == 'fork'
            found = _run(input_file_path, cuts, key, pattern, use_fork)
            if found >= 0:
                return offset + found
        return -1