#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests of build.py: AERON_INPUTS=<Maven repository with the official jars> JAVA_HOME=<JDK 21> python3 -I aeron/test_build.py"""

import contextlib
import hashlib
import importlib.util
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
INPUTS = os.environ["AERON_INPUTS"]
OUT = "com/openexchange/aeron-all/1.54.3-oe.1/aeron-all-1.54.3-oe.1.jar"
ELECTION = "io/aeron/cluster/Election.class"

sys.dont_write_bytecode = True
spec = importlib.util.spec_from_file_location("build", os.path.join(HERE, "build.py"))
build = importlib.util.module_from_spec(spec)
spec.loader.exec_module(build)


class BuildTest(unittest.TestCase):

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = os.path.join(tmp.name, "aeron")
        self.repo = os.path.join(tmp.name, "repo")
        shutil.copytree(HERE, self.dir)
        with open(os.path.join(HERE, "pins.json")) as f:
            self.pins = json.load(f)

    def build(self, inputs=INPUTS):
        with open(os.path.join(self.dir, "pins.json"), "w") as f:
            json.dump(self.pins, f)
        return subprocess.run([sys.executable, "-I", os.path.join(self.dir, "build.py"), "--inputs", inputs, "--repo",
                               self.repo], capture_output=True, text=True)

    def refused(self, needle, **kw):
        r = self.build(**kw)
        self.assertEqual(1, r.returncode, r.stdout)
        self.assertIn(needle, r.stderr)
        self.assertFalse(os.path.exists(self.repo))

    def edit_patch(self, old, new):
        path = os.path.join(self.dir, "aeron-1.54.3.patch")
        with open(path) as f:
            text = f.read()
        self.assertIn(old, text)
        with open(path, "w") as f:
            f.write(text.replace(old, new, 1))

    def pin_patch(self):
        with open(os.path.join(self.dir, "aeron-1.54.3.patch"), "rb") as f:
            self.pins["patch"]["sha256"] = hashlib.sha256(f.read()).hexdigest()

    def test_two_builds_are_the_pinned_jar(self):
        jars = []
        for _ in range(2):
            r = self.build()
            self.assertEqual(0, r.returncode, r.stderr)
            with open(os.path.join(self.repo, OUT), "rb") as f:
                jars.append(f.read())
            shutil.rmtree(self.repo)
        self.assertEqual(jars[0], jars[1])

    def test_only_the_pinned_entries_differ_and_the_version_stays(self):
        self.assertEqual(0, self.build().returncode)
        with zipfile.ZipFile(os.path.join(INPUTS, self.pins["inputs"]["jar"]["path"])) as a, \
                zipfile.ZipFile(os.path.join(self.repo, OUT)) as b:
            self.assertEqual(a.namelist(), b.namelist())
            self.assertEqual(sorted(self.pins["classes"]), sorted(n for n in a.namelist() if a.read(n) != b.read(n)))
            self.assertIn(b"1.54.3", b.read("io/aeron/AeronVersion.class"))

    def test_another_input_is_refused(self):
        for name in ("jar", "sources", "agrona"):
            with self.subTest(name=name):
                good = self.pins["inputs"][name]["sha256"]
                self.pins["inputs"][name]["sha256"] = "0" * 64
                self.refused(f"{name} ")
                self.pins["inputs"][name]["sha256"] = good
        self.refused("is missing", inputs=self.dir)

    def test_an_edited_patch_is_refused(self):
        self.edit_patch("return logPosition;", "return logPosition ;")
        self.refused("patch ")

    def test_a_patch_that_does_not_apply_is_refused(self):
        self.edit_patch(" package io.aeron.cluster;", " package io.aeron.clusters;")
        self.pin_patch()
        self.refused("git apply --check failed")

    def test_a_patch_of_another_file_is_refused(self):
        self.pins["sources"].remove("io/aeron/cluster/Election.java")
        self.refused("the patch changes")

    def test_other_class_bytes_are_refused(self):
        self.pins["classes"][ELECTION] = "0" * 64
        self.refused(f"{ELECTION} has sha256")

    def test_a_class_too_many_or_too_few_is_refused(self):
        pin = self.pins["classes"].pop(ELECTION)
        self.refused("pins.json names")
        self.pins["classes"].update({ELECTION: pin, "io/aeron/cluster/Other.class": "0" * 64})
        self.refused("pins.json names")

    def test_another_jar_is_refused(self):
        self.pins["jar_sha256"] = "0" * 64
        self.refused("the built jar")

    def test_a_jar_with_any_other_difference_is_refused(self):
        self.assertEqual(0, self.build().returncode)
        official = os.path.join(INPUTS, self.pins["inputs"]["jar"]["path"])
        good = os.path.join(self.repo, OUT)
        build.check_jar(official, good, self.pins["classes"])
        with zipfile.ZipFile(good) as z:
            entries = [(i, z.read(i)) for i in z.infolist()]
        other = "io/aeron/cluster/ConsensusModule.class"
        cases = {
            "changed entries are": [(i, d + b"x" if i.filename == other else d) for i, d in entries],
            "their order or their times": entries[::-1],
            "has sha256": [(i, d + b"x" if i.filename == ELECTION else d) for i, d in entries],
        }
        for needle, content in cases.items():
            with self.subTest(needle=needle):
                bad = os.path.join(self.repo, "bad.jar")
                with zipfile.ZipFile(bad, "w") as z:
                    for i, d in content:
                        z.writestr(zipfile.ZipInfo(i.filename, i.date_time), d)
                err = io.StringIO()
                with contextlib.redirect_stderr(err), self.assertRaises(SystemExit):
                    build.check_jar(official, bad, self.pins["classes"])
                self.assertIn(needle, err.getvalue())


if __name__ == "__main__":
    unittest.main()
