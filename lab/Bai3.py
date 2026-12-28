def _read_rows(f, n, initial):
    pending = initial
    pos = 0

    for _ in range(2 * n):
        if pos == len(pending):
            pending = f.readline().split()
            pos = 0

        if len(pending) - pos >= n:
            if pos == 0 and len(pending) == n:
                row = pending
            else:
                row = pending[pos:pos + n]

            pos += n
            yield row
        else:
            row = pending[pos:]

            while len(row) < n:
                line = f.readline()
                if not line:
                    raise ValueError("Invalid matrix input")

                pending = line.split()
                take = min(n - len(row), len(pending))
                row.extend(pending[:take])
                pos = take

            yield row


def _pack_b(B, n, wb, block_size):
    bits = wb * 8
    half = 1 << (bits - 1)
    base = (1 << bits) - 1

    spans = [
        (j, min(j + block_size, n))
        for j in range(0, n, block_size)
    ]

    biases = [
        half * ((1 << (bits * (end - start))) - 1) // base
        for start, end in spans
    ]

    columns = [[] for _ in spans]
    from_bytes = int.from_bytes

    for row in B:
        pieces = [
            (x + half).to_bytes(wb, "little")
            for x in row
        ]

        for j, (start, end) in enumerate(spans):
            packed = from_bytes(
                b"".join(pieces[start:end]),
                "little"
            )
            columns[j].append(packed - biases[j])

    blocks = [
        (columns[j], (end - start) * wb, biases[j])
        for j, (start, end) in enumerate(spans)
    ]

    return blocks, half


def _multiply_rows(A, n, blocks, wb, half, start, end,
                   compressed):
    result = []
    main_diag = []
    secondary_diag = []
    total = 0

    from_bytes = int.from_bytes
    fmt = {1: "B", 2: "H", 4: "I", 8: "Q"}.get(wb)

    for i in range(start, end):
        if compressed:
            ar = list(map(int, A[i].split()))
        else:
            ar = A[i]

        row = []
        extend = row.extend

        zeros = ar.count(0)

        if zeros == n:
            row = [0] * n

        else:
            sparse = zeros * 3 >= n

            if sparse:
                active = [
                    (k, x)
                    for k, x in enumerate(ar)
                    if x
                ]

            for packed, length, bias in blocks:
                if sparse:
                    z = sum([
                        x * packed[k]
                        for k, x in active
                    ]) + bias
                else:
                    z = sum([
                        x * y
                        for x, y in zip(ar, packed)
                    ]) + bias

                data = z.to_bytes(length, "little")

                if fmt is not None:
                    values = memoryview(data).cast(fmt)
                    extend([x - half for x in values])
                else:
                    extend([
                        from_bytes(data[j:j + wb], "little") - half
                        for j in range(0, length, wb)
                    ])

        result.append(row)
        main_diag.append(row[i])
        secondary_diag.append(row[n - 1 - i])
        total += sum(row)

    return result, main_diag, secondary_diag, total


def _process_rows(pipe, args):
    try:
        A, n, blocks, wb, half, start, end, compressed = args

        # Gioi han kich thuoc moi lan gui ket qua.
        batch = max(1, 262144 // n)

        for lo in range(start, end, batch):
            hi = min(lo + batch, end)

            part = _multiply_rows(
                A, n, blocks, wb, half,
                lo, hi, compressed
            )

            pipe.send(part)

    finally:
        pipe.close()


def _merge_part(output, part):
    rows, dm, ds, total = part

    output["matrix"].extend(rows)
    output["diag_main"].extend(dm)
    output["diag_secondary"].extend(ds)
    output["total_sum"] += total


def MAIN(input_file):
    with open(input_file, "rb") as f:
        header = f.readline().split()
        n = int(header[0])

        rows = _read_rows(f, n, header[1:])

        compressed = n > 1800

        A = []
        max_a = 0

        for _ in range(n):
            tokens = next(rows)
            row = list(map(int, tokens))

            max_a = max(max_a, max(row), -min(row))

            if compressed:
                A.append(b" ".join(tokens))
            else:
                A.append(row)

        B = []
        max_b = 0

        if not compressed:
            for _ in range(n):
                row = list(map(int, next(rows)))
                max_b = max(max_b, max(row), -min(row))
                B.append(row)

            bound = n * max_a * max_b
            wb = max(1, (bound.bit_length() + 8) // 8)

        else:
            # Khong luu toan bo B duoi dang Python int.
            bound = n * max_a * 1000000000
            wb = max(1, (bound.bit_length() + 8) // 8)

            B = (
                list(map(int, tokens))
                for tokens in rows
            )

        # Can bao dam moi phan tu B cung dong goi duoc.
        if max_a == 0:
            return {
                "matrix": [[0] * n for _ in range(n)],
                "diag_main": [0] * n,
                "diag_secondary": [0] * n,
                "total_sum": 0
            }

        if not compressed and max_b == 0:
            return {
                "matrix": [[0] * n for _ in range(n)],
                "diag_main": [0] * n,
                "diag_secondary": [0] * n,
                "total_sum": 0
            }

        # Uu tien kich thuoc co the dung memoryview.cast.
        if wb == 3:
            wb = 4
        elif wb in (6, 7):
            wb = 8

        # Dieu chinh so cot theo kich thuoc so nguyen.
        if n <= 128:
            block_size = n
        elif wb <= 2:
            block_size = 384
        elif wb <= 4:
            block_size = 256
        elif wb <= 8:
            block_size = 160
        else:
            block_size = 128

        blocks, half = _pack_b(B, n, wb, block_size)

        del B

    output = {
        "matrix": [],
        "diag_main": [],
        "diag_secondary": [],
        "total_sum": 0
    }

    if n == 1:
        part = _multiply_rows(
            A, n, blocks, wb, half, 0, 1, compressed
        )
        _merge_part(output, part)
        return output

    # Ma tran nho: tranh chi phi khoi tao process.
    if n <= 96:
        mid = n // 2
        right = []
        errors = []

        def run_right():
            try:
                right.append(
                    _multiply_rows(
                        A, n, blocks, wb, half,
                        mid, n, compressed
                    )
                )
            except Exception as exc:
                errors.append(exc)

        worker = threading.Thread(target=run_right)
        worker.start()

        try:
            left = _multiply_rows(
                A, n, blocks, wb, half,
                0, mid, compressed
            )
        finally:
            worker.join()

        if errors:
            raise errors[0]

        _merge_part(output, left)
        _merge_part(output, right[0])

        return output

    # Dieu chinh so tien trinh theo khoi luong tinh toan.
    if n <= 160:
        workers = 2
    elif n <= 320:
        workers = 4
    elif n <= 640:
        workers = 8
    elif n <= 1000:
        workers = 12
    else:
        workers = 16

    workers = min(workers, multiprocessing.cpu_count(), n)
    workers = max(2, workers)

    ctx = multiprocessing.get_context("fork")

    cuts = [
        i * n // workers
        for i in range(workers + 1)
    ]

    children = []
    batch = max(1, 262144 // n)

    try:
        for i in range(1, workers):
            start = cuts[i]
            end = cuts[i + 1]

            reader, writer = ctx.Pipe(False)

            args = (
                A, n, blocks, wb, half,
                start, end, compressed
            )

            process = ctx.Process(
                target=_process_rows,
                args=(writer, args)
            )

            process.start()
            writer.close()

            children.append(
                (process, reader, start, end)
            )

        # Main process cung truc tiep tinh toan.
        first = _multiply_rows(
            A, n, blocks, wb, half,
            0, cuts[1], compressed
        )

        _merge_part(output, first)
        del first

        for process, reader, start, end in children:
            for _ in range(start, end, batch):
                _merge_part(output, reader.recv())

    except BaseException:
        for process, reader, start, end in children:
            if process.is_alive():
                process.terminate()
        raise

    finally:
        for process, reader, start, end in children:
            reader.close()

        for process, reader, start, end in children:
            process.join()

    if any(p.exitcode for p, r, s, e in children):
        raise RuntimeError("Matrix worker failed")

    return output