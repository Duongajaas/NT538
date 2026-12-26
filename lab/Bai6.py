_TOKEN = re.compile(rb'\S+')
_SPACE = re.compile(rb'\s')
_INF = 1 << 63
_MASK = (1 << 31) - 1
_OFFSET = 1000000000


def _dense(keys, bound):
    # Split on the first coordinate. Return each half ordered by the second.
    xs = [k >> 31 for k in keys]
    ys = [k & _MASK for k in keys]
    if xs[0] == xs[-1]:
        gap = min(b-a for a, b in zip(ys, ys[1:]))
        return min(bound, gap*gap)

    def visit(lo, hi):
        if hi-lo <= 12:
            best = bound
            for i in range(lo, hi):
                for j in range(i+1, hi):
                    dx = xs[j] - xs[i]
                    if dx*dx >= best:
                        break
                    dy = ys[j] - ys[i]
                    best = min(best, dx*dx + dy*dy)
            return best, sorted((ys[i], xs[i]) for i in range(lo, hi))
        mid = (lo+hi)//2
        left, a = visit(lo, mid)
        right, b = visit(mid, hi)
        best = min(left, right)
        both = a + b
        both.sort()
        if best:
            center = xs[mid]
            strip = [(y, x) for y, x in both if (x-center)**2 < best]
            for i, (y, x) in enumerate(strip):
                for j in range(i+1, min(i+8, len(strip))):
                    yy, xx = strip[j]
                    dy = yy-y
                    if dy*dy >= best:
                        break
                    dx = xx-x
                    best = min(best, dx*dx + dy*dy)
        return best, both

    return visit(0, len(keys))[0]


def _scan_packed(keys, bound, retry=True):
    n = len(keys)
    if n < 2 or not bound:
        return bound
    # _tighten passes sorted keys when retry is False.
    if retry:
        keys.sort()
    mask = _MASK
    for i in range(1, n, max(1, n//128)):
        a, b = keys[i-1], keys[i]
        dx = (b >> 31) - (a >> 31)
        dy = (b & mask) - (a & mask)
        bound = min(bound, dx*dx + dy*dy)
    if not bound:
        return 0
    span = (math.isqrt(bound-1)+1) << 31
    prev = keys[0]
    for i in range(1, n):
        key = keys[i]
        cutoff = key - span
        if prev > cutoff:
            if i >= 128 and keys[i-128] > cutoff:
                if retry:
                    return _tighten(keys, bound)
                return _dense(keys, bound)
            x, y = key >> 31, key & mask
            j, other = i-1, prev
            while other > cutoff:
                dx = x - (other >> 31)
                dy = y - (other & mask)
                dist = dx*dx + dy*dy
                if dist < bound:
                    if not dist:
                        return 0
                    bound = dist
                    span = (math.isqrt(dist-1)+1) << 31
                    cutoff = key - span
                if not j:
                    break
                j -= 1
                other = keys[j]
        prev = key
    return bound


def _tighten(keys, bound):
    xs = [k >> 31 for k in keys]
    ys = [k & _MASK for k in keys]
    if xs[-1]-xs[0] < max(ys)-min(ys):
        rotated = [(y << 31) + x + _OFFSET for x, y in zip(xs, ys)]
        rotated.sort()
        return _scan_packed(rotated, bound, False)
    min_gap = _INF
    px, py = xs[0], ys[0]
    for x, y in zip(xs[1:], ys[1:]):
        dx, dy = x-px, y-py
        if dx and dx < min_gap:
            min_gap = dx
        dist = dx*dx + dy*dy
        if dist < bound:
            bound = dist
            if not bound:
                return 0
        px, py = x, y
    if min_gap*min_gap >= bound:
        return bound
    return _scan_packed(keys, bound, False)


def _local(tokens):
    if len(tokens) < 4:
        return 0.0
    xs = list(map(int, tokens[::2]))
    ys = list(map(int, tokens[1::2]))
    if max(xs)-min(xs) < max(ys)-min(ys):
        xs, ys = ys, xs
    keys = [(x << 31) + y + _OFFSET for x, y in zip(xs, ys)]
    return round(math.sqrt(_scan_packed(keys, _INF)), 4)


def _run_worker(slot, data, cuts, cursor, grid, swap, bound, ordered, signs,
                store, lengths, results, edges, ranges, alignment, barrier):
    try:
        tokens = data[cuts[slot]:cuts[slot + 1]].split()
        if alignment is not None:
            workers = len(lengths)
            alignment[slot] = len(tokens)
            if tokens:
                alignment[workers + slot] = int(tokens[0])
            barrier.wait()
            if min(alignment[:workers]) == 0:
                lengths[slot] = -1
                return
            prefix = sum(alignment[:slot])
            if (prefix + len(tokens)) % 2:
                if slot + 1 == workers:
                    lengths[slot] = -1
                    if not ordered:
                        barrier.wait()
                    return
                tokens.append(alignment[workers + slot + 1])
            if prefix % 2:
                del tokens[0]
        count = len(tokens) // 2
        lengths[slot] = count if len(tokens) % 2 == 0 else -1
        if not count or lengths[slot] < 0 or bound == 0:
            if not ordered:
                barrier.wait()
            results[slot] = bound
            return
        if swap and not ordered:
            pairs = zip(map(int, tokens[1::2]), map(int, tokens[::2]))
        else:
            numbers = map(int, tokens)
            pairs = zip(numbers, numbers)
        del tokens
        if ordered:
            last_x, last_y = next(pairs)
            first_x, first_y = last_x, last_y
            best = 1 << 63
            for x, y in pairs:
                dx, dy = x-last_x, y-last_y
                if (dx < 0 if signs[0] else dx > 0) or (dy < 0 if signs[1] else dy > 0):
                    lengths[slot] = -1
                    return
                d = dx*dx + dy*dy
                if d < best:
                    best = d
                last_x, last_y = x, y
            edges[4*slot:4*slot+4] = [first_x, first_y, last_x, last_y]
            results[slot] = best
            return

        origin, width = grid
        workers = len(lengths)
        last = workers - 1
        radius = math.isqrt(bound - 1) if bound else 0
        buckets = [[] for _ in range(workers)]
        for x, y in pairs:
            offset = x - origin
            group, residual = divmod(offset, width)
            if group < 0:
                group = 0
            elif group > last:
                group = last
                residual = width
            key = (y << 31) + (x + 1000000000)
            buckets[group].append(key)
            # Any improving pair crosses at most one boundary, and its
            # right endpoint lies within radius units of that boundary.
            if group and residual < radius:
                buckets[group-1].append(key)
        size = sum(map(len, buckets))
        with cursor.get_lock():
            pos = cursor.value
            cursor.value = pos + size
        if pos + size > len(store):
            lengths[slot] = -1
            barrier.wait()
            return
        view = memoryview(store).cast("B").cast("q")
        row = slot * (workers + 1)
        ranges[row] = pos
        for i, bucket in enumerate(buckets):
            end = pos + len(bucket)
            store[pos:end] = bucket
            ranges[row+i+1] = end
            pos = end
        del buckets, bucket
        results[slot] = bound
        barrier.wait()
        if not bound or min(lengths) < 0:
            return
        slab = []
        for i in range(workers):
            column = i * (workers + 1) + slot
            slab.extend(view[ranges[column]:ranges[column+1]].tolist())
        if len(slab) < 2:
            return
        results[slot] = _scan_packed(slab, bound)
    except BaseException:
        if barrier is not None:
            barrier.abort()
        raise


def _single_raw(data, start, n, end=None, worker_limit=12):
    if end is None:
        end = len(data)
    workers = min(worker_limit, 8, max(2, n // 40000))
    cuts = [start]
    align = False
    for i in range(1, workers):
        target = start + (end-start)*i//workers
        stop = data.find(b'\n', target, min(end, target+128))
        if stop < 0:
            align = True
            match = _SPACE.search(data, target, end)
            if match is None:
                return None
            stop = match.start()
        if stop + 1 <= cuts[-1]:
            return None
        cuts.append(stop + 1)
    cuts.append(end)
    sample = []
    for lo, hi in zip(cuts[:1] if align else cuts, cuts[1:]):
        # Drop the last token because the byte sample may end mid-coordinate.
        tokens = data[lo:min(lo+2048, hi)].split()[:-1]
        sample.extend(zip(map(int, tokens[::2]), map(int, tokens[1::2])))
    if len(sample) < 2:
        return None
    xs, ys = zip(*sample)
    signs = (xs[0] <= xs[-1], ys[0] <= ys[-1])
    ordered = (list(xs) == sorted(xs, reverse=not signs[0]) and
               list(ys) == sorted(ys, reverse=not signs[1]))
    swap = max(xs)-min(xs) < max(ys)-min(ys)
    sample = sorted((y,x) for x,y in sample) if swap else sorted(sample)
    bound = min((x-u)**2 + (y-v)**2 for (x,y),(u,v) in zip(sample, sample[1:]))
    origin = sample[0][0]
    width = max(1, math.isqrt(bound) + 1, (sample[-1][0] - origin + workers) // workers)
    grid = origin, width
    ctx = multiprocessing.get_context('fork')
    lengths = ctx.RawArray('i', workers)
    results = ctx.RawArray('Q', [1 << 63]*workers)
    edges = ctx.RawArray('i', 4*workers)
    cursor = None if ordered else ctx.Value("i", 0)
    store = None if ordered else ctx.RawArray('q', 2*n)
    alignment = ctx.RawArray('i', 2*workers) if align else None
    barrier = ctx.Barrier(workers, timeout=45) if align or not ordered else None
    ranges = ctx.RawArray('i', workers * (workers + 1)) if not ordered else None
    args = (data, cuts, cursor, grid, swap, bound, ordered, signs,
            store, lengths, results, edges, ranges, alignment, barrier)
    jobs = []
    try:
        for slot in range(1, workers):
            proc = ctx.Process(target=_run_worker, args=(slot,) + args)
            proc.start()
            jobs.append(proc)
        _run_worker(0, *args)
    except BaseException:
        if barrier is not None:
            barrier.abort()
        raise
    finally:
        for proc in jobs:
            proc.join()
    if any(proc.exitcode for proc in jobs):
        raise RuntimeError('Closest pair worker failed')
    if min(lengths) <= 0 or sum(lengths) != n:
        return None
    best = min(results)
    if ordered and best:
        for i in range(4, 4*workers, 4):
            dx, dy = edges[i]-edges[i-2], edges[i+1]-edges[i-1]
            if (dx < 0 if signs[0] else dx > 0) or (dy < 0 if signs[1] else dy > 0):
                return None
            best = min(best, dx*dx + dy*dy)
    return round(math.sqrt(best),4)


def _line_end(data, start, n):
    # Locate the nth newline with native byte counts, then a short final scan.
    end = len(data)
    width = max(256, n * 12)
    while start < end:
        stop = min(end, start + width)
        count = data.count(b'\n', start, stop)
        if count >= n:
            break
        n -= count
        start = stop
        width *= 2
    if start == end:
        return end
    while stop - start > 1024:
        mid = (start + stop) // 2
        count = data.count(b'\n', start, mid)
        if count >= n:
            stop = mid
        else:
            start = mid
            n -= count
    for _ in range(n):
        start = data.index(b'\n', start, stop) + 1
    return start


def _model_ranges(data, q, start):
    datasets, ends = [], []
    for i in range(q):
        newline = data.find(b'\n', start, start + 64)
        if newline < 0:
            return None
        header = data[start:newline].strip()
        if not header.isdigit():
            return None
        n = int(header)
        if not 1 <= n <= 300000:
            return None
        start = newline + 1
        datasets.append((start, n))
        start = _line_end(data, start, n) if i + 1 < q else len(data)
        ends.append(start)
    return datasets, ends


def _batch(data, jobs, cursor, results, team):
    while True:
        with cursor.get_lock():
            k = cursor.value
            if k >= len(jobs):
                return
            cursor.value = k+1
        i, start, n, end = jobs[k]
        if n >= 96000 and team > 1 and isinstance(data, bytes):
            ans = _single_raw(data, start, n, end, team)
            if ans is not None:
                results[i] = ans
                continue
        tokens = data[start:end]
        if isinstance(tokens, bytes):
            tokens = tokens.split()
        results[i] = _local(tokens) if len(tokens) == 2*n else -1.0


def _dispatch(data, jobs):
    ctx = multiprocessing.get_context('fork')
    jobs.sort(key=lambda job: -job[2])
    cores = min(16, multiprocessing.cpu_count())
    workers = min(len(jobs), cores, max(2, sum(job[2] for job in jobs)//20000))
    team = max(1, cores//workers)
    results = ctx.RawArray('d', len(jobs))
    cursor = ctx.Value('i', 0)
    args = (data, jobs, cursor, results, team)
    children = []
    try:
        for _ in range(1, workers):
            child = ctx.Process(target=_batch, args=args)
            child.start()
            children.append(child)
        _batch(*args)
    finally:
        for child in children:
            child.join()
    if any(p.exitcode for p in children):
        raise RuntimeError('Closest pair worker failed')
    return list(results)


def _half(tokens, lo, hi, swap, result):
    first = 2 * lo + swap
    second = 2 * lo + 1 - swap
    xs = map(int, tokens[first:2*hi:2])
    ys = map(int, tokens[second:2*hi:2])
    keys = [(x << 31) + y + _OFFSET for x, y in zip(xs, ys)]
    keys.sort()
    result[lo:hi] = keys


def _split_model(tokens, n):
    # Both sorted runs are merged by the final scan.
    ctx = multiprocessing.get_context('fork')
    store = ctx.RawArray('q', n)
    sample = list(map(int, tokens[:256]))
    xs, ys = sample[::2], sample[1::2]
    swap = int(max(xs)-min(xs) < max(ys)-min(ys))
    mid = n//2
    child = ctx.Process(target=_half, args=(tokens, mid, n, swap, store))
    child.start()
    try:
        _half(tokens, 0, mid, swap, store)
    finally:
        child.join()
    if child.exitcode:
        raise RuntimeError("Parallel coordinate parsing failed")
    keys = memoryview(store).cast('B').cast('q').tolist()
    return round(math.sqrt(_scan_packed(keys, _INF)), 4)


def MAIN(input_file_path):
    with open(input_file_path, 'rb') as stream:
        data = stream.read()
    header = _TOKEN.search(data)
    q = int(header.group())
    if q == 1:
        size = _TOKEN.search(data, header.end())
        n = int(size.group())
        if n == 1:
            return [0.0]
        if n >= 24000:
            ans = _single_raw(data, size.end(), n, worker_limit=min(16, multiprocessing.cpu_count()))
            if ans is not None:
                return [ans]
        return [_split_model(data[size.end():].split(), n)]

    newline = data.find(b'\n', header.end(), header.end()+3)
    if newline >= 0:
        ranges = _model_ranges(data, q, newline+1)
        if ranges:
            datasets, ends = ranges
            jobs = [(i, start, n, ends[i]) for i, (start, n) in enumerate(datasets)]
            answers = _dispatch(data, jobs)
            if min(answers) >= 0:
                return answers

    tokens = data.split()
    pos = 1
    jobs = []
    for i in range(q):
        n = int(tokens[pos])
        end = pos + 1 + 2*n
        jobs.append((i, pos+1, n, end))
        pos = end
    return _dispatch(tokens, jobs)
