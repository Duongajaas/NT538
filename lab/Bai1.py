def _worker(path, start, end, out, index):
    with open(path, "rb") as f:
        f.seek(start)
        data = f.read(end - start)

    # 1. Dùng List Comprehension sum([x for ...]) thay vì Generator sum(x for ...)
    # 2. Xóa bỏ kiểm tra (b"." not in data) để tránh duyệt bộ nhớ 2 lần. 
    # map(float, ...) ép kiểu thành công cho cả số nguyên lẫn số thập phân ở C-level.
    out[index] = int(sum([
        x for x in map(float, data.split())
        if x > 0 and x % 3 == 0
    ]))


def MAIN(input_file_path):
    with open(input_file_path, "rb") as f:
        f.readline() # Bỏ dòng N
        base = f.tell()
        f.seek(0, 2)
        end = f.tell()

    size = end - base
    if size <= 0:
        return 0

    # THRESHOLD CHIẾN THUẬT: Với size < 300KB (~20.000 - 40.000 số),
    # chạy tuần tự trực tiếp trên Main Process loại bỏ 100% chi phí fork()
    if size < 300000:
        with open(input_file_path, "rb") as f:
            f.seek(base)
            tokens = f.read().split()
        return int(sum([x for x in map(float, tokens) if x > 0 and x % 3 == 0]))

    # Dữ liệu lớn (N gần 10^6): Tận dụng tối đa 16 Cores của hệ thống
    workers = 16
    step = size // workers
    cuts = [base]

    with open(input_file_path, "rb") as f:
        for i in range(1, workers):
            pos = base + i * step
            if pos >= end:
                break
            f.seek(pos)
            chunk = f.read(32)
            k = 0
            while k < len(chunk) and chunk[k] > 32:
                k += 1
            cuts.append(pos + k if k < len(chunk) else end)

    cuts.append(end)

    jobs = [
        (cuts[i], cuts[i + 1])
        for i in range(len(cuts) - 1)
        if cuts[i] < cuts[i + 1]
    ]

    num_jobs = len(jobs)
    if num_jobs == 0:
        return 0

    # Sử dụng Linux fork + RawArray
    ctx = multiprocessing.get_context("fork")
    out = ctx.RawArray("q", num_jobs)
    processes = []

    for i, (start, end_pos) in enumerate(jobs):
        p = ctx.Process(
            target=_worker,
            args=(input_file_path, start, end_pos, out, i)
        )
        p.start()
        processes.append(p)

    for p in processes:
        p.join()

    return sum(out)
