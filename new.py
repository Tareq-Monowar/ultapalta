
import threading
import time

TEXT = """distributed systems are fun
map reduce is a programming model
dryad generalizes map reduce into a dag
fun fun fun distributed computing"""


# ==========================================
# VERTEX 1: READ
# ==========================================
def vertex_read(inputs):
    print("[VERTEX read] loading input as a table of lines")

    return TEXT.strip().split("\n")


# ==========================================
# VERTEX 2: SPLIT
# ==========================================
def vertex_split(inputs):
    lines = inputs["read"]

    print("[VERTEX split] splitting every line into words")

    words = []

    for line in lines:
        words.extend(line.split())

    return words


# ==========================================
# VERTEX 3: GROUP
# ==========================================
def vertex_group(inputs):
    words = inputs["split"]

    print("[VERTEX group] grouping words into buckets")

    groups = {}

    for word in words:
        groups.setdefault(word, []).append(word)

    return groups


# ==========================================
# VERTEX 4: COUNT
# ==========================================
def vertex_count(inputs):
    groups = inputs["group"]

    print("[VERTEX count] counting word occurrences")

    return {
        word: len(bucket)
        for word, bucket in groups.items()
    }


# ==========================================
# VERTEX 5: SORT
# ==========================================
def vertex_sort(inputs):
    counts = inputs["count"]

    print("[VERTEX sort] sorting counts highest to lowest")

    return sorted(
        counts.items(),
        key=lambda kv: -kv[1]
    )


# ==========================================
# VERTEX 6: WORD LENGTHS
# ==========================================
def vertex_word_lengths(inputs):
    words = inputs["split"]

    print("[VERTEX word_lengths] calculating average word length")

    time.sleep(0.2)

    return sum(len(word) for word in words) / len(words)


# ==========================================
# DEFINE THE DAG
# ==========================================
DAG = {
    "read": {
        "deps": [],
        "fn": vertex_read
    },

    "split": {
        "deps": ["read"],
        "fn": vertex_split
    },

    "group": {
        "deps": ["split"],
        "fn": vertex_group
    },

    "count": {
        "deps": ["group"],
        "fn": vertex_count
    },

    "sort": {
        "deps": ["count"],
        "fn": vertex_sort
    },

    "word_lengths": {
        "deps": ["split"],
        "fn": vertex_word_lengths
    }
}


# ==========================================
# DAG VALIDATION
# ==========================================
def validate_dag(dag):

    indegree = {}
    dependents = {}

    for name, node in dag.items():

        indegree[name] = len(node["deps"])
        dependents[name] = []

        for dep in node["deps"]:

            if dep not in dag:
                raise ValueError(
                    f"Unknown dependency '{dep}' in vertex '{name}'"
                )

            dependents[dep].append(name)

    queue = [
        name for name in dag
        if indegree[name] == 0
    ]

    visited = 0

    while queue:

        current = queue.pop(0)
        visited += 1

        for child in dependents[current]:

            indegree[child] -= 1

            if indegree[child] == 0:
                queue.append(child)

    if visited != len(dag):
        raise ValueError("Cycle detected in DAG!")


# ==========================================
# JOB MANAGER
# ==========================================
def run_dag(dag):

    validate_dag(dag)

    results = {}
    errors = {}

    lock = threading.Lock()

    threads = {}

    # Each vertex has an event to signal completion
    done = {
        name: threading.Event()
        for name in dag
    }

    # --------------------------------------
    # WORKER FUNCTION
    # --------------------------------------
    def worker(name, node):

        try:

            # Wait for all dependencies to finish
            for dep in node["deps"]:
                done[dep].wait()

            # Collect dependency results
            with lock:

                failed = [
                    dep for dep in node["deps"]
                    if dep in errors
                ]

                if failed:
                    raise RuntimeError(
                        f"Dependencies failed: {failed}"
                    )

                inputs = {
                    dep: results[dep]
                    for dep in node["deps"]
                }

            # Execute the vertex
            start = time.time()

            output = node["fn"](inputs)

            # Store the result safely
            with lock:
                results[name] = output

            elapsed = time.time() - start

            print(
                f"[JOB MANAGER] vertex '{name}' "
                f"finished in {elapsed:.3f}s"
            )

        except Exception as exc:

            with lock:
                errors[name] = exc

            print(
                f"[JOB MANAGER] vertex '{name}' failed: {exc}"
            )

        finally:

            # Notify dependent vertices
            done[name].set()

    # --------------------------------------
    # CREATE THREADS
    # --------------------------------------
    for name, node in dag.items():

        t = threading.Thread(
            target=worker,
            args=(name, node)
        )

        threads[name] = t

    print("\n[JOB MANAGER] starting all vertices")

    # Start all threads
    for t in threads.values():
        t.start()

    # Wait for all threads
    for t in threads.values():
        t.join()

    # Report errors after execution
    if errors:

        failed = ", ".join(errors.keys())

        raise RuntimeError(
            f"DAG execution failed in: {failed}"
        )

    return results


# ==========================================
# MAIN FUNCTION
# ==========================================
def main():

    try:

        results = run_dag(DAG)

        print("\n[JOB MANAGER] FINAL OUTPUT")
        print("-" * 40)

        print("\nTop 5 word counts:")

        for word, count in results["sort"][:5]:
            print(f"  {word:12s} {count}")

        print(
            f"\nAverage word length: "
            f"{results['word_lengths']:.2f}"
        )

    except (ValueError, RuntimeError) as exc:

        print(f"\n[JOB MANAGER] ERROR: {exc}")


# ==========================================
# PROGRAM ENTRY POINT
# ==========================================
if __name__ == "__main__":
    main()
