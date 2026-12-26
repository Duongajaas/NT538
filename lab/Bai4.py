_TOKEN = re.compile(rb'\S+')


def _exchange(slot, state, use_pipe):
    data, cuts, heads, meta, numbers, strings, barrier = state
    workers = len(cuts) - 1
    tokens = data[cuts[slot]:cuts[slot+1]].split()
    # Speculate that every chunk starts with a value. Validate before exchange.
    meta[slot] = len(tokens)
    try:
        values = list(map(int, tokens[::2]))
    except ValueError:
        values = None
    if values is not None:
        meta[workers+slot] = min(values, default=1000000000)
        meta[2*workers+slot] = max(values, default=-1000000000)
    barrier.wait()
    counts = meta[:workers]
    before = sum(counts[:slot])
    odd = before & 1
    if any(x & 1 for x in counts):
        if (before + len(tokens)) & 1:
            tokens.append(heads[slot+1])
        if odd:
            values = list(map(int, tokens[1::2]))
            meta[workers+slot] = min(values, default=1000000000)
            meta[2*workers+slot] = max(values, default=-1000000000)
        barrier.wait()
    labels = tokens[odd+1::2]
    del tokens
    low = min(meta[workers:2*workers])
    high = max(meta[2*workers:3*workers])
    width = (high-low)//workers+1
    nums = [[] for _ in range(workers)]
    names = [[] for _ in range(workers)]
    for v, s in zip(values, labels):
        k = (high-v)//width
        nums[k].append(v)
        names[k].append(s)
    del values, labels

    # A boundary inside a pair belongs after its label.
    pos = (before+1)//2
    start = cuts[slot] + (len(heads[slot]) if odd else 0)
    view = memoryview(strings).cast('B')
    nv = memoryview(numbers).cast('B').cast('i')
    for k in range(workers):
        block = nums[k]
        blob = b'\n'.join(names[k])
        idx = 3*workers + 4*(slot*workers+k)
        meta[idx:idx+4] = pos, len(block), start, len(blob)
        for j, x in enumerate(block, pos):
            nv[j] = -x
        view[start:start+len(blob)] = blob
        pos += len(block)
        start += len(blob)
    del nums, names
    barrier.wait()
    # Concatenate in file order, so ties retain their original order.
    rows = []
    for source in range(workers):
        idx = 3*workers + 4*(source*workers+slot)
        pos, count, start, size = meta[idx:idx+4]
        if count:
            names = bytes(view[start:start+size]).split(b'\n')
            rows.extend(zip(nv[pos:pos+count], names))
    upper = high - slot*width
    rows = _radix(rows, -upper, width-1-upper)
    blob = b'\n'.join([s for v, s in rows])
    if use_pipe:
        return [-v for v, s in rows], blob

    # Reuse the input buffers only after all workers have read their slices.
    if rows:
        blob += b'\n'
    meta[slot] = len(rows)
    meta[workers+slot] = len(blob)
    barrier.wait()
    pos = sum(meta[:slot])
    start = sum(meta[workers:workers+slot])
    view[start:start+len(blob)] = blob
    for i,(v, s) in enumerate(rows, pos):
        nv[i] = -v


def _child(slot, state, writer):
    try:
        part = _exchange(slot, state, writer is not None)
        if writer is not None:
            writer.send(part)
    except BaseException:
        state[-1].abort()
        raise
    finally:
        if writer is not None:
            writer.close()


def _distributed(data, start, n, workers):
    ctx = multiprocessing.get_context('fork')
    cuts = [start]
    heads = [b'']
    for i in range(1, workers):
        pos = start+(len(data)-start)*i//workers
        window = data[pos:pos+512]
        match = re.search(rb'\n\s*(\S+)', window) or re.search(rb'\s+(\S+)', window)
        if match and pos+match.start(1)>cuts[-1]:
            cut = pos+match.start(1)
            cuts.append(cut)
            heads.append(_TOKEN.match(data, cut).group())
    cuts.append(len(data))
    workers = len(cuts)-1
    if workers < 2:
        return None
    meta = ctx.RawArray('q', 3*workers+4*workers*workers)
    state = (data, cuts, heads, meta, ctx.RawArray('i', n),
             ctx.RawArray('B', len(data)), ctx.Barrier(workers, timeout=30))
    children = []
    readers = []
    use_pipe = n >= 600000
    try:
        for i in range(1, workers):
            writer = None
            if use_pipe:
                reader, writer = ctx.Pipe(False)
                readers.append(reader)
            p = ctx.Process(target=_child, args=(i, state, writer))
            try:
                p.start()
                children.append(p)
            finally:
                if writer is not None:
                    writer.close()
        first = _exchange(0, state, use_pipe)
        if use_pipe:
            nums, blob = first
            out = list(zip(nums, blob.decode().split('\n')))
            for reader in readers:
                nums, blob = reader.recv()
                out.extend(zip(nums, blob.decode().split('\n')))
        for p in children:
            p.join()
            if p.exitcode:
                raise RuntimeError("Sort worker failed")
    except BaseException:
        state[-1].abort()
        for p in children:
            if p.is_alive():
                p.terminate()
            p.join()
        raise
    finally:
        for reader in readers:
            reader.close()
    if use_pipe:
        return out
    numbers = memoryview(state[4]).cast('B').cast('i').tolist()
    view = memoryview(state[5]).cast('B')
    size = sum(meta[workers:2*workers])
    names = bytes(view[:size-1]).decode().split('\n')
    return list(zip(numbers, names))

_DATA = None

def _tiny(a):
    for i in range(1, len(a)):
        x = a[i]
        if x >= a[i-1]:
            continue
        lo, hi = 0, i
        while lo < hi:
            m = (lo+hi)//2
            if x < a[m]:
                hi = m
            else:
                lo = m+1
        a[lo+1:i+1] = a[lo:i]
        a[lo] = x
    return a


def _radix(a, base=None, limit=None):
    n = len(a)
    if n <= 20:
        return _tiny(a)
    if base is None:
        base, limit = min(a)[0], max(a)[0]
    span = limit - base
    if not span:
        return list(zip([base]*n, _names([s for v, s in a])))
    shift = max(0, span.bit_length()-min(17,(n*2).bit_length()))
    bins = [None]*((span >> shift)+1)
    for p in a:
        k = (p[0]-base) >> shift
        b = bins[k]
        if b is None:
            bins[k] = p
        elif type(b) is tuple:
            bins[k] = [b, p]
        else:
            b.append(p)
    result = []
    for b in bins:
        if b is None:
            continue
        if type(b) is tuple:
            result.append(b)
        elif len(b) == 2:
            x, y = b
            result.extend(b if x<=y else (y, x))
        else:
            result.extend(_radix(b))
    return result


def _names(a):
    stack = [(a, 0)]
    out = []
    while stack:
        a, d = stack.pop()
        if len(a)<=24:
            out.extend(_tiny(a))
            continue
        x, y = min(a), max(a)
        if x==y:
            out.extend(a)
            continue
        while d<len(x) and x[d]==y[d]:
            d += 1
        bins = [[] for _ in range(257)]
        for s in a:
            bins[s[d]+1 if len(s)>d else 0].append(s)
        out.extend(bins[0])
        stack.extend((g, d+1) for g in reversed(bins[1:]) if g)
    return out


def _run(job):
    mode, a, b = job
    values, labels = _DATA
    if mode == 5:
        counts = collections.Counter()
        for line, freq in collections.Counter(values[a:b].split(b'\n')).items():
            tokens = line.split()
            if len(tokens)%2:
                return None
            it = iter(tokens)
            for pair in zip(it, it):
                counts[pair] += freq
        return counts
    if mode == 0:
        tokens = values[a:b].split()
        if len(tokens) % 2:
            return None
        it = iter(tokens)
        return collections.Counter(zip(it, it))
    if mode == 1:
        return all(values[i-1] < values[i] for i in range(a, b))
    if mode == 2:
        return all(values[i-1] > values[i] or
                   (values[i-1] == values[i] and labels[i-1] <= labels[i])
                   for i in range(a, b))
    if mode == 4:
        nums, names = [], []
        for k, group in a:
            nums.extend([-k]*len(group))
            names.extend(_names(group))
        return nums, b'\n'.join(names)
    rows = [(-v, s) for v, s in zip(values, labels) if a <= v < b]
    if not rows:
        return [], b''
    rows = _radix(rows, 1-b,-a)
    return [-x for x, s in rows], b'\n'.join([s for x, s in rows])


def _send(job, pipe):
    try:
        pipe.send(_run(job))
    finally:
        pipe.close()


def _parts(jobs, n):
    if len(jobs) == 1:
        mode, a, b = jobs[0]
        if mode == 4:
            k, group = a[0]
            pivot = min(group)
            left = [x for x in group if x == pivot]
            right = [x for x in group if x != pivot]
            if not right:
                mid = len(group)//2
                left, right = group[:mid], group[mid:]
            jobs = [(4,[(k, left)], None),(4,[(k, right)]+a[1:], None)]
        else:
            mid = (a+b)//2
            jobs = [(3, mid, b),(3, a, mid)]
    ctx = multiprocessing.get_context('fork')
    children = []
    try:
        for job in jobs[1:]:
            reader, writer = ctx.Pipe(False)
            child = ctx.Process(target=_send, args=(job, writer))
            child.start()
            writer.close()
            children.append((child, reader))
        yield _run(jobs[0])
        for p, r in children:
            yield r.recv()
    except BaseException:
        for p, r in children:
            if p.is_alive():
                p.terminate()
        raise
    finally:
        for p, r in children:
            r.close()
            p.join()


def _counts(data, start, n, workers):
    global _DATA
    lines = data[start:start+16384].split(b'\n')[:-1]
    mode = 5 if len(lines)>=32 and len(set(lines))*2<len(lines) else 0
    cuts = [start]
    for i in range(1, workers):
        pos = start+(len(data)-start)*i//workers
        end = data.find(b'\n', pos, pos+256)
        if end < 0:
            mode = 0
            match = re.search(rb'\s(?=[+-]?\d+\s)', data[pos:pos+256])
            if not match:
                return None
            end = pos+match.start()
        if cuts[-1] < end+1 < len(data):
            cuts.append(end+1)
    if len(cuts) < 2:
        return None
    cuts.append(len(data))
    _DATA = data, None
    parts = list(_parts([(mode, a, b) for a, b in zip(cuts, cuts[1:])], n))
    if any(x is None for x in parts):
        return None
    counts = collections.Counter()
    for part in parts:
        for (v, s), freq in part.items():
            counts[(-int(v), s)] += freq
    out = []
    for key in _radix(list(counts)):
        out.extend([(-key[0], key[1].decode())]*counts[key])
    return out


def _main(path):
    global _DATA
    with open(path,'rb') as f:
        data = f.read()
    header = re.search(rb'\S+', data)
    n = int(header.group())
    workers = min(8, max(2,(n+24999)//25000))
    if n >= 6000:
        start = header.end()
        it = iter(data[start:start+16384].split()[:2048])
        sample = list(zip(it, it))
        if len(set(sample))*2 < len(sample):
            ans = _counts(data, start, n, workers)
            if ans is not None:
                return ans
    # A partial last token from the sample must never be parsed as an integer.
    if n >= 80000:
        probe = [int(x) for x, s in sample[:-1]]
        if (len(set(probe))*2 > len(probe)
                and any(x>y for x, y in zip(probe, probe[1:]))
                and any(x<y for x, y in zip(probe, probe[1:]))):
            ans = _distributed(data, start, n, min(16, max(2, (n+17999)//18000)))
            if ans is not None:
                return ans
    tokens = data.split()
    del data, header
    values = list(map(int, tokens[1::2]))
    labels = tokens[2::2]
    del tokens
    if n == 1:
        return [(values[0], labels[0].decode())]
    _DATA = values, labels
    sample = values[::max(1, n//256)]
    if n >= 2048:
        up = all(x<y for x, y in zip(sample, sample[1:]))
        if up or (sample[0] != sample[-1] and all(x>=y for x, y in zip(sample, sample[1:]))):
            jobs = [(1 if up else 2, 1+i*(n-1)//workers,
                     1+(i+1)*(n-1)//workers) for i in range(workers)]
            if all(list(_parts(jobs, n))):
                names = b'\n'.join(labels).decode().split('\n')
                if up:
                    return list(zip(reversed(values), reversed(names)))
                return list(zip(values, names))
    if len(set(sample))*2 < len(sample):
        groups = collections.defaultdict(list)
        if min(values) == max(values):
            groups[-values[0]] = labels
        else:
            for v, s in zip(values, labels):
                groups[-v].append(s)
        target = max(1, n//workers)
        jobs, chunk, size = [], [], 0
        for k, _ in _radix([(v, b'') for v in groups]):
            a = groups[k]
            if len(a)>target:
                x, y = min(a), max(a)
                d = 0
                while d<len(x) and x[d]==y[d]:
                    d += 1
                bins = [[] for _ in range(257)]
                for s in a:
                    bins[s[d]+1 if len(s)>d else 0].append(s)
            else:
                bins = [a]
            for group in bins:
                if not group:
                    continue
                if chunk and size+len(group)//2>=target and len(jobs)<workers-1:
                    jobs.append((4, chunk, None))
                    chunk, size = [], 0
                chunk.append((k, group))
                size += len(group)
        jobs.append((4, chunk, None))
    else:
        workers = 2 if n < 30000 else 3 if n < 75000 else 4 if n < 200000 else 8
        keys = _radix([(v, b'') for v in sample])
        bounds = [min(values)]
        for i in range(1, workers):
            x = keys[i*len(keys)//workers][0]
            if x>bounds[-1]:
                bounds.append(x)
        bounds.append(max(values)+1)
        jobs = [(3, a, b) for a, b in zip(bounds, bounds[1:])][::-1]
    out = []
    for nums, blob in _parts(jobs, n):
        if nums:
            out.extend(zip(nums, blob.decode().split('\n')))
    return out


def MAIN(input_file_path):
    global _DATA
    try:
        return _main(input_file_path)
    finally:
        _DATA = None
