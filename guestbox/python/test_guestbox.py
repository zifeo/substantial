import unittest
from pathlib import Path

from guestbox import Files, Guest


def engine(name, **limits):
    path = Path(__file__).resolve().parents[1] / "engines" / name / "engine.wasm"
    return Guest(name, path.read_bytes(), **limits)


class TestGuestbox(unittest.TestCase):
    def test_entry_filename(self):
        run = engine("python").start(
            "async def main(host, input): return main.__code__.co_filename",
            name="review.py",
        )
        self.assertEqual(run.turn["end"], {"Done": "review.py"})

    def test_working_copy(self):
        data = {"a": b"abc", "src/b": b"\0\xff", "unused": b"-"}
        opened = []

        def read(path):
            opened.append(path)
            return data[path]

        files = Files({k: len(v) for k, v in data.items()}, read)
        self.assertEqual(
            [entry["name"] for entry in files.list()], ["a", "src", "unused"]
        )
        self.assertEqual(opened, [])
        shell, python = engine("shell"), engine("python")
        run = shell.start(
            """cd /workspace
if [ -z "$seen" ]; then
    seen=yes
    rg abc a
    echo changed > changed
else
    python3 -c 'print(open("changed").read().strip()); print(open("src/b","rb").read().hex())'
fi""",
            files=files,
            python=python,
        )
        self.assertEqual(run.turn["end"]["Done"]["stdout"], "abc\n")
        self.assertEqual(run.again()["end"]["Done"]["stdout"], "changed\n00ff\n")
        self.assertEqual(opened, ["a", "src/b"])
        self.assertLessEqual(run.memory, 64 << 20)
        files.write("a", b"\xff\x00")
        self.assertEqual(files.read("a"), b"\xff\x00")
        self.assertEqual(data["a"], b"abc")
        with self.assertRaises(ValueError):
            files.read("../a")
        guest = engine("luau")
        result = guest.start(
            'return function(h) return h:fs("read", "changed") end', files=files
        )
        self.assertEqual(result.turn["end"]["Done"], "changed\n")
        self.assertEqual(opened, ["a", "src/b"])

    def test_shell_interpreters(self):
        shell = engine("shell")
        files = Files({}, lambda name: self.fail(name))
        for name in ("python3", "js", "luau"):
            result = shell.start(name, files=files).turn["end"]["Done"]
            self.assertEqual(result["status"], 127, result)
        js, lua = engine("javascript"), engine("luau")
        command = """cd /workspace &&
js -e 'fs("write","number",argv[0])' 42 &&
luau -e 'print(fs("read","number"))'"""
        run = shell.start(command, files=files, javascript=js, luau=lua)
        self.assertEqual(run.turn["end"]["Done"]["stdout"], "42\n", run.turn)
        with self.assertRaises(ValueError):
            shell.start("js", files=files, javascript=lua)
        with self.assertRaises(ValueError):
            shell.start("js", files=files, javascript=js, calls=["js"])

    def test_turns(self):
        js = engine("javascript")
        script = "export default async (h, n) => h.double(await h.ask(n))"
        run = js.start(script, 42, functions={"double": lambda x: 2 * x}, calls=["ask"])
        (call,) = run.turn["calls"]
        self.assertEqual(call["args"], [42])
        self.assertEqual(run.answer(call["id"], 21)["end"], {"Done": 42})
        (call,) = run.again(1)["calls"]
        self.assertIn("Failed", run.fail(call["id"], "Denied", "closed")["end"])

    def test_bound(self):
        run = engine("javascript", compute_ms=25).start(
            "export default () => { while(true){} }"
        )
        self.assertEqual(run.turn["end"]["Stopped"]["bound"], "Compute")

    def test_reader(self):
        files = Files({"x": 1}, lambda path: b"a", read_only=True)
        self.assertEqual(files.read("x"), b"a")
        with self.assertRaises(ValueError):
            files.write("x", "new")


if __name__ == "__main__":
    unittest.main()
