import os
import sys
import tempfile
import random
import time
import heapq
import shutil
import string
import gc

MEMORY_LIMIT_MB = 500
MEMORY_LIMIT_BYTES = MEMORY_LIMIT_MB * 1024 * 1024

def get_rss_mb():
    try:
        import psutil
        return psutil.Process().memory_info().rss / (1024*1024)
    except Exception:
        try:
            import resource
            rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            if rss > 1024*1024:
                return rss / (1024*1024)
            return rss / 1024.0
        except Exception:
            return None

def format_bytes(b):
    if b is None:
        return "N/A"
    if b < 10240:
        return f"{int(b)} B"
    return f"{b/1024/1024:.2f} MB"

_last_out_len = 0

def print_status(file_bytes=None, aux_bytes=0, label=""):
    global _last_out_len
    rss_mb = get_rss_mb()
    file_part = f"file: {format_bytes(file_bytes)}" if file_bytes is not None else ""
    aux_part = f"aux: {format_bytes(aux_bytes)}"
    rss_part = f"RSS: {rss_mb:.2f} MB" if rss_mb is not None else ""
    status = "(normal)" if aux_bytes <= MEMORY_LIMIT_BYTES else "(exceeded)"
    parts = [p for p in (label, file_part, aux_part, rss_part) if p]
    out = " | ".join(parts) + f" {status}"
    full = "\r" + out
    pad = _last_out_len - len(full)
    if pad > 0:
        full = full + (" " * pad)
    sys.stdout.write(full)
    sys.stdout.flush()
    _last_out_len = len(full)

def gen_random_date():
    y = random.randint(2000, 2025)
    m = random.randint(1, 12)
    d = random.randint(1, 28)
    hh = random.randint(0, 23)
    mm = random.randint(0, 59)
    ss = random.randint(0, 59)
    return f"{y:04d}-{m:02d}-{d:02d} {hh:02d}:{mm:02d}:{ss:02d}"

def gen_random_str(max_len=20):
    length = random.randint(1, max_len)
    chars = string.ascii_letters + string.digits
    return ''.join(random.choice(chars) for _ in range(length))

def record_generator(min_bytes):
    size = 0
    while size < min_bytes:
        key = random.randint(0, 10**9)
        randstr = gen_random_str(20)
        date = gen_random_date()
        line = f"{key}\t{randstr}\t{date}\n"
        encoded_len = len(line.encode("utf-8"))
        yield line, encoded_len
        size += encoded_len

def generate_input_file(path, min_bytes=10 * 1024 * 1024, flush_every=4096):
    rec_count = 0
    size_bytes = 0
    with open(path, "w", encoding="utf-8") as f:
        gen = record_generator(min_bytes)
        for line, ln_bytes in gen:
            f.write(line)
            rec_count += 1
            size_bytes += ln_bytes
            if rec_count % flush_every == 0:
                try:
                    f.flush()
                    os.fsync(f.fileno())
                except:
                    pass
    try:
        size_bytes = os.path.getsize(path)
    except:
        pass
    print_status(file_bytes=size_bytes, aux_bytes=0, label="Generating")
    sys.stdout.write("\n")
    print(f"Generated {rec_count} records, {size_bytes} bytes ({size_bytes/(1024*1024):.2f} MB)")
    return path

def parse_record(line):
    parts = line.rstrip("\n").split("\t", 1)
    try:
        key = int(parts[0])
    except:
        key = 0
    return key, line

def in_memory_sort(infile, outfile, descending=True):
    print("Starting In-memory Sort")
    file_bytes = os.path.getsize(infile) if os.path.exists(infile) else None
    print_status(file_bytes=file_bytes, aux_bytes=0, label="Before in-memory load")
    used_bytes = 0
    lines = []
    with open(infile, "r", encoding="utf-8") as f:
        for i, line in enumerate(f, 1):
            lines.append(line)
            used_bytes += len(line.encode("utf-8"))
            if i % 1024 == 0:
                print_status(file_bytes=file_bytes, aux_bytes=used_bytes, label="Loading")
            if used_bytes > MEMORY_LIMIT_BYTES:
                sys.stdout.write("\n")
                print("Memory limit exceeded during in-memory load. Aborting in-memory sort.")
                return False
    print_status(file_bytes=file_bytes, aux_bytes=used_bytes, label="Sorting buffer")
    sys.stdout.write("\n")
    lines.sort(key=lambda ln: int(ln.split("\t",1)[0]), reverse=descending)
    with open(outfile, "w", encoding="utf-8") as fo:
        fo.writelines(lines)
    lines = None
    used_bytes = 0
    gc.collect()
    print_status(file_bytes=file_bytes, aux_bytes=0, label="After in-memory sort (aux cleared)")
    sys.stdout.write("\n")
    print(f"In-memory sort completed, output: {outfile}")
    return True

def write_run_to_file(fileobj, run_lines):
    if not run_lines:
        return
    fileobj.write("__RUN_START__\n")
    fileobj.writelines(run_lines)
    fileobj.write("__RUN_END__\n")
    fileobj.flush()

def balanced_multiway_merge(infile, outfile, m=8, descending=True):
    print("Starting Balanced Multiway Merge (Original)")
    tmpdir = tempfile.mkdtemp(prefix="bmw_")
    bpaths = [os.path.join(tmpdir, f"b{i}.txt") for i in range(m)]
    bfiles = [open(p, "w", encoding="utf-8") for p in bpaths]
    run_buf = []
    run_buf_bytes = 0
    prev_key = None
    cur_b = 0
    max_run_bytes = max(1 * 1024 * 1024, MEMORY_LIMIT_BYTES // (m * 4))
    with open(infile, "r", encoding="utf-8") as f:
        for line in f:
            key, _ = parse_record(line)
            if prev_key is None:
                run_buf = [line]
                run_buf_bytes = len(line.encode("utf-8"))
                prev_key = key
            else:
                descending_ok = (key <= prev_key) if descending else (key >= prev_key)
                if descending_ok and (run_buf_bytes + len(line.encode("utf-8")) <= max_run_bytes):
                    run_buf.append(line)
                    run_buf_bytes += len(line.encode("utf-8"))
                    prev_key = key
                else:
                    write_run_to_file(bfiles[cur_b], run_buf)
                    cur_b = (cur_b + 1) % m
                    run_buf = [line]
                    run_buf_bytes = len(line.encode("utf-8"))
                    prev_key = key
    if run_buf:
        write_run_to_file(bfiles[cur_b], run_buf)
    for bf in bfiles:
        try:
            bf.close()
        except:
            pass
    input_files = bpaths[:]
    output_files = [os.path.join(tmpdir, f"c{i}.txt") for i in range(m)]
    cycle = 0
    try:
        while True:
            total_input_bytes = sum(os.path.getsize(p) for p in input_files if os.path.exists(p))
            print_status(file_bytes=None, aux_bytes=total_input_bytes, label=f"Merge pass {cycle} start")
            nonempty_inputs = [p for p in input_files if os.path.exists(p) and os.path.getsize(p) > 0]
            if len(nonempty_inputs) == 1 and os.path.getsize(nonempty_inputs[0]) > 0:
                final_candidate = nonempty_inputs[0]
                with open(final_candidate, "r", encoding="utf-8") as fin, open(outfile, "w", encoding="utf-8") as fout:
                    inside = False
                    for line in fin:
                        if line == "__RUN_START__\n":
                            inside = True
                            continue
                        if line == "__RUN_END__\n":
                            inside = False
                            continue
                        if inside:
                            fout.write(line)
                print_status(file_bytes=os.path.getsize(outfile), aux_bytes=0, label="Completed")
                sys.stdout.write("\n")
                return True
            ofs = [open(p, "w", encoding="utf-8") for p in output_files]
            readers = [open(p, "r", encoding="utf-8") for p in input_files]
            active = True
            out_idx = 0
            while active:
                runs = []
                total_run_bytes = 0
                for r in readers:
                    run_lines = []
                    while True:
                        line = r.readline()
                        if not line:
                            break
                        if line == "__RUN_START__\n":
                            continue
                        if line == "__RUN_END__\n":
                            break
                        run_lines.append(line)
                    runs.append(run_lines)
                    total_run_bytes += sum(len(x.encode("utf-8")) for x in run_lines)
                if all(len(r) == 0 for r in runs):
                    active = False
                    break
                print_status(file_bytes=None, aux_bytes=total_run_bytes, label=f"Merging pass {cycle}")
                heap = []
                for i, run in enumerate(runs):
                    if run:
                        key, _ = parse_record(run[0])
                        heapq.heappush(heap, ((-key if descending else key), i, 0))
                merged_lines = []
                while heap:
                    _, ri, idx = heapq.heappop(heap)
                    line = runs[ri][idx]
                    merged_lines.append(line)
                    next_idx = idx + 1
                    if next_idx < len(runs[ri]):
                        nk, _ = parse_record(runs[ri][next_idx])
                        heapq.heappush(heap, ((-nk if descending else nk), ri, next_idx))
                write_run_to_file(ofs[out_idx], merged_lines)
                out_idx = (out_idx + 1) % m
            for r in readers:
                try:
                    r.close()
                except:
                    pass
            for o in ofs:
                try:
                    o.close()
                except:
                    pass
            input_files, output_files = output_files, input_files
            cycle += 1
            sys.stdout.write("\n")
    finally:
        try:
            shutil.rmtree(tmpdir)
        except:
            pass
        gc.collect()
        print_status(file_bytes=None, aux_bytes=0, label="After cleanup (aux cleared)")
        sys.stdout.write("\n")
    return False

def two_way_external_merge(infile, outfile, descending=True):
    print("Starting Two-way External Merge (Optimized)")
    tmpdir = tempfile.mkdtemp(prefix="twoway_")
    try:
        chunk_limit = max(1 * 1024 * 1024, MEMORY_LIMIT_BYTES // 8)
        runs = []
        buf = []
        buf_bytes = 0
        with open(infile, "r", encoding="utf-8") as f:
            for line in f:
                buf.append(line)
                buf_bytes += len(line.encode("utf-8"))
                if buf_bytes >= chunk_limit:
                    buf.sort(key=lambda ln: int(ln.split("\t",1)[0]), reverse=descending)
                    path = os.path.join(tmpdir, f"run{len(runs)}.txt")
                    with open(path, "w", encoding="utf-8") as rf:
                        rf.writelines(buf)
                    runs.append(path)
                    buf = []
                    buf_bytes = 0
        if buf:
            buf.sort(key=lambda ln: int(ln.split("\t",1)[0]), reverse=descending)
            path = os.path.join(tmpdir, f"run{len(runs)}.txt")
            with open(path, "w", encoding="utf-8") as rf:
                rf.writelines(buf)
            runs.append(path)
        print_status(file_bytes=None, aux_bytes=sum(os.path.getsize(r) for r in runs if os.path.exists(r)), label="Initial runs")
        sys.stdout.write("\n")
        pass_num = 0
        while len(runs) > 1:
            new_runs = []
            for i in range(0, len(runs), 2):
                if i+1 >= len(runs):
                    new_runs.append(runs[i])
                    continue
                a, b = runs[i], runs[i+1]
                out_path = os.path.join(tmpdir, f"run_merged_{pass_num}_{i//2}.txt")
                with open(a, "r", encoding="utf-8") as fa, open(b, "r", encoding="utf-8") as fb, open(out_path, "w", encoding="utf-8") as fo:
                    la = fa.readline()
                    lb = fb.readline()
                    used_bytes = 0
                    while la or lb:
                        if la and lb:
                            try:
                                ka = int(la.split("\t",1)[0])
                            except:
                                ka = 0
                            try:
                                kb = int(lb.split("\t",1)[0])
                            except:
                                kb = 0
                            take_a = (ka >= kb) if descending else (ka <= kb)
                            if take_a:
                                fo.write(la)
                                used_bytes += len(la.encode("utf-8"))
                                la = fa.readline()
                            else:
                                fo.write(lb)
                                used_bytes += len(lb.encode("utf-8"))
                                lb = fb.readline()
                        elif la:
                            fo.write(la)
                            used_bytes += len(la.encode("utf-8"))
                            la = fa.readline()
                        else:
                            fo.write(lb)
                            used_bytes += len(lb.encode("utf-8"))
                            lb = fb.readline()
                        if used_bytes % (512*1024) < 1:
                            print_status(file_bytes=None, aux_bytes=used_bytes, label=f"Merging pass {pass_num}")
                new_runs.append(out_path)
                try:
                    os.remove(a)
                except:
                    pass
                try:
                    os.remove(b)
                except:
                    pass
            runs = new_runs
            pass_num += 1
            total_runs_bytes = sum(os.path.getsize(r) for r in runs if os.path.exists(r))
            print_status(file_bytes=None, aux_bytes=total_runs_bytes, label=f"After pass {pass_num}")
            sys.stdout.write("\n")
        if runs:
            shutil.move(runs[0], outfile)
        else:
            open(outfile, "w", encoding="utf-8").close()
        print_status(file_bytes=os.path.getsize(outfile) if os.path.exists(outfile) else None, aux_bytes=0, label="Completed")
        sys.stdout.write("\n")
        return True
    finally:
        try:
            shutil.rmtree(tmpdir)
        except:
            pass
        gc.collect()
        print_status(file_bytes=None, aux_bytes=0, label="After cleanup (aux cleared)")
        sys.stdout.write("\n")

def select_algorithm():
    print("Choose sorting method:")
    print("1) Balanced Multiway Merge (Original)")
    print("2) Balanced Multiway Merge (Optimized)")
    print("3) Two-way External Merge (Optimized)")
    while True:
        choice = input("Enter 1, 2 or 3: ").strip()
        if choice in ("1", "2", "3"):
            return int(choice)
        print("Invalid selection. Please enter 1, 2 or 3.")

def main():
    choice = select_algorithm()
    infile = "input_records.txt"
    outfile = "sorted_output.txt"
    target_size_mb = 20
    if not os.path.exists(infile) or os.path.getsize(infile) < target_size_mb*1024*1024:
        generate_input_file(infile, min_bytes=target_size_mb * 1024 * 1024)
    else:
        print_status(file_bytes=os.path.getsize(infile), aux_bytes=0, label="Input file already exists")
        sys.stdout.write("\n")
    start = time.time()
    if choice == 1:
        balanced_multiway_merge(infile, outfile, m=8, descending=True)
    elif choice == 2:
        ok = in_memory_sort(infile, outfile, descending=True)
        if not ok:
            balanced_multiway_merge(infile, outfile, m=12, descending=True)
    else:
        two_way_external_merge(infile, outfile, descending=True)
    end = time.time()
    elapsed = end - start
    print(f"\nTotal time: {elapsed:.2f} seconds")
    print("Done.")

if __name__ == "__main__":
    main()
