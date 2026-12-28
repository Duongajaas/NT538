from library4students import *

_FIELD = re.compile(rb'\S+')
_SPACE = re.compile(rb'\s')
_LIMIT = 200000000


def _pair(n, q):
    a, b = 0, 1
    for bit in range(n.bit_length()-1, -1, -1):
        c = a*((b << 1)-a) % q
        d = (a*a+b*b) % q
        if (n >> bit) & 1:
            a, b = d, (c+d) % q
        else:
            a, b = c, d
    return a, b


def _low_table(block, q):
    low = [0, 1]
    a, b = 0, 1
    for i in range(2, block+1):
        c = a+b
        if c >= q:
            c -= q
        if c == 0 and b == 1:
            return low, i
        low.append(c)
        a, b = b, c
    return low, 0


def _stride_table(step, count, q):
    # T^step has determinant 1 for both (even) strides used here.
    a, b = _pair(step, q)
    trace = (2*b-a) % q
    prev_a, cur_a = 0, a
    prev_b, cur_b = 1, (b-a) % q
    table = [(0, 1)]
    for _ in range(count):
        table.append((cur_a,cur_b))
        prev_a, cur_a = cur_a, (trace*cur_a-prev_a) % q
        prev_b, cur_b = cur_b, (trace*cur_b-prev_b) % q
    return table


def _build(q, shift):
    if not shift:
        return None
    block = 1 << shift
    low, period = _low_table(block, q)
    if period:
        return low, period, shift, None, None
    if shift == 10:
        middle = _stride_table(block, block-1, q)
        high = _stride_table(block*block, _LIMIT >> (shift*2), q)
        middle = [(c,d,c+d) for c,d in middle]
        high = [(a,b,a+b) for a,b in high]
        return low, 0, shift, middle, high
    # Store F(r+1) alongside F(r) so the hot loop uses the same index twice.
    return low, 0, shift, _stride_table(block, _LIMIT >> shift, q), low[1:]


def _header(stream):
    buf = stream.read(128)
    while True:
        fields = _FIELD.finditer(buf)
        first = next(fields, None)
        second = next(fields, None)
        if second and second.end() < len(buf):
            return int(first.group()), int(second.group()), second.end()
        extra = stream.read(4096)
        if not extra:
            if second:
                return int(first.group()), int(second.group()), second.end()
            raise ValueError('Missing N or Q')
        buf += extra


# Keep the last table in each process. Forked children inherit it.
_cache = (None, None)
_workers = []
_lock = threading.Lock()


def _table(key):
    global _cache
    if key != _cache[0]:
        _cache = (key, _build(*key))
    return _cache[1]


def _compute(tokens, q, table, binary):
    if binary:
        result = bytearray(4 * len(tokens))
        out = memoryview(result).cast('I')
    else:
        result = out = [0] * len(tokens)
    if table is None:
        for i, x in enumerate(map(int, tokens)):
            out[i] = _pair(x, q)[0]
        return result

    low, period, shift, middle, extra = table
    mask = (1 << shift) - 1
    if period:
        for i, x in enumerate(map(int, tokens)):
            out[i] = low[x % period]
    elif shift == 14:
        for i, x in enumerate(map(int, tokens)):
            a, b = middle[x >> shift]
            r = x & mask
            out[i] = (a * extra[r] + b * low[r]) % q
    else:
        twice = shift * 2
        for i, x in enumerate(map(int, tokens)):
            a, b, ab = extra[x >> twice]
            c, d, cd = middle[(x >> shift) & mask]
            r = x & mask
            prod = b * d
            out[i] = ((ab * cd - prod) * low[r+1] + (a * c + prod) * low[r]) % q
    return result


def _chunk(job, binary):
    path, start, end, key = job
    q = key[0]
    with open(path, 'rb') as f:
        f.seek(start)
        tokens = f.read(end-start).split()
    table = _table(key)
    count = len(tokens)
    if q <= 256 and table and table[1]:
        low, period = table[:2]
        if binary:
            return bytes(low[x % period] for x in map(int, tokens))
        return [low[x % period] for x in map(int, tokens)]
    if count >= 512:
        sample = tokens[::max(1, count//96)]
        values = None
        if len(set(sample))*2 < len(sample):
            unique = list(dict.fromkeys(tokens))
            answers = _compute(unique, q, table, False)
            if len(unique) == 1:
                if binary:
                    return answers[0].to_bytes(4, 'little') + count.to_bytes(4, 'little') + b'R'
                return answers * count
            lookup = dict(zip(unique, answers))
            values = map(lookup.get, tokens)
        elif table and max(map(int, sample)) < len(table[0]):
            low = table[0]
            try:
                values = [low[x] for x in map(int, tokens)]
            except IndexError:
                pass
        if values is not None:
            if not binary:
                return values if isinstance(values, list) else list(values)
            buf = bytearray(4*count)
            view = memoryview(buf).cast('I')
            for i, val in enumerate(values):
                view[i] = val
            return buf
    return _compute(tokens, q, table, binary)


def _serve(conn, job):
    try:
        while True:
            conn.send_bytes(_chunk(job, True))
            job = conn.recv()
    except EOFError:
        pass
    finally:
        conn.close()


def _stop_workers():
    while _workers:
        proc, conn = _workers.pop()
        conn.close()
        if proc.is_alive():
            proc.terminate()
        proc.join()


def _parallel(jobs):
    ctx = multiprocessing.get_context('fork')
    key = jobs[0][3]
    table = _table(key)
    compact = key[0] <= 256 and table and table[1]
    try:
        for i, job in enumerate(jobs[1:]):
            if i < len(_workers):
                _workers[i][1].send(job)
                continue
            parent, child = ctx.Pipe()
            proc = ctx.Process(target=_serve, args=(child, job), daemon=True)
            try:
                proc.start()
            except BaseException:
                parent.close()
                raise
            finally:
                child.close()
            _workers.append((proc, parent))

        result = _chunk(jobs[0], False)
        for proc, conn in _workers[:len(jobs)-1]:
            payload = conn.recv_bytes()
            if compact:
                result.extend(payload)
            elif len(payload) % 4 == 0:
                result.extend(memoryview(payload).cast('I').tolist())
            else:
                # A constant chunk uses a 9-byte packet, distinct from uint32 arrays.
                value = int.from_bytes(payload[:4], 'little')
                count = int.from_bytes(payload[4:8], 'little')
                result.extend([value]*count)
        return result
    except BaseException:
        _stop_workers()
        raise


def _cuts(f, start, end, workers):
    cuts = [start]
    for i in range(1, workers):
        pos = start + (end-start)*i//workers
        f.seek(pos-1)
        if f.read(1).isspace():
            if cuts[-1] < pos < end:
                cuts.append(pos)
            continue
        while pos < end:
            block = f.read(128)
            match = _SPACE.search(block)
            if match:
                pos += match.end()
                break
            if not block:
                break
            pos += len(block)
        if cuts[-1] < pos < end:
            cuts.append(pos)
    if len(cuts) == 1:
        f.seek(start)
        cuts.append(start + _FIELD.search(f.read()).end())
    cuts.append(end)
    return cuts


def MAIN(input_file_path):
    with open(input_file_path, 'rb') as f:
        n, q, start = _header(f)
        if q == 1:
            return [0] * n
        if n == 1:
            f.seek(start)
            return [_pair(int(f.read()), q)[0]]
        end = f.seek(0, 2)
        # Avoid assigning whole chunks of trailing whitespace to workers.
        span = 256
        while end > start:
            pos = max(start, end-span)
            f.seek(pos)
            tail = f.read(end-pos).rstrip()
            if tail:
                end = pos + len(tail)
                break
            end = pos
            span *= 2
        workers = min(16, multiprocessing.cpu_count(), max(2, (n+14999)//15000))
        cuts = _cuts(f, start, end, workers)
    shift = 0 if n < 96 else (10 if n < 65536 else 14)
    key = q, shift
    jobs = [(input_file_path, a, b, key) for a, b in zip(cuts, cuts[1:])]
    with _lock:
        result = _parallel(jobs)
        if len(result) != n:
            raise ValueError("Incorrect query count")
        return result