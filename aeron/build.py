#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Build com.openexchange:aeron-all from the official aeron-all jar and aeron-1.54.3.patch. See README.md.

  python3 -I aeron/build.py --inputs ~/.m2/repository --repo <Maven repository to write into>

Nothing is downloaded. Every input, every compiled class and the finished jar must have the sha256 that pins.json names;
anything else stops the build with exit 1 and writes nothing into --repo.
"""

import argparse
import hashlib
import json
import os
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import zipfile
import zlib

HERE = os.path.dirname(os.path.abspath(__file__))


def refuse(msg):
    print(f"build.py: {msg}", file=sys.stderr)
    sys.exit(1)


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def read(path):
    with open(path, "rb") as f:
        return f.read()


def pinned(path, want, what):
    """The bytes of a file whose sha256 is pinned."""
    if not os.path.isfile(path):
        refuse(f"{what} {path} is missing")
    data = read(path)
    if sha256(data) != want:
        refuse(f"{what} {path} has sha256 {sha256(data)}; pins.json pins {want}")
    return data


def patched_sources(sources_jar, patch, names, work):
    """Extract the sources the patch changes, apply it without fuzz, and hold it to exactly those files."""
    touched = sorted(re.findall(r"^\+\+\+ b/(\S+)", read(patch).decode(), re.M))
    if touched != sorted(names):
        refuse(f"the patch changes {touched}; pins.json names {sorted(names)}")
    tree = os.path.join(work, "src")
    with zipfile.ZipFile(sources_jar) as z:
        for name in names:
            z.extract(name, tree)
    # inside another work tree git would take the paths relative to that repository and skip them without an error
    env = dict(os.environ, GIT_CEILING_DIRECTORIES=work)
    for args in (["--check"], [], ["--check", "--reverse"]):
        r = subprocess.run(["git", "apply", *args, patch], cwd=tree, env=env, capture_output=True, text=True)
        if r.returncode != 0:
            refuse(f"git apply {' '.join(args)} failed:\n{r.stderr}")
    return tree


def compile_classes(java_home, tree, names, class_path, work):
    """The compiler settings are those of Aeron's own build, so line numbers and parameter names stay in the classes."""
    javac = os.path.join(java_home, "bin", "javac")
    if not os.path.isfile(javac):
        refuse(f"no javac in {java_home}: set JAVA_HOME to a JDK 21")
    version = subprocess.run([javac, "-version"], capture_output=True, text=True).stdout.strip()
    if not re.match(r"javac 21(\.|$)", version):
        refuse(f"needs JDK 21, {javac} is {version!r}")
    out = os.path.join(work, "classes")
    os.mkdir(out)
    r = subprocess.run([javac, "--release", "17", "-proc:none", "-g", "-parameters", "-encoding", "UTF-8",
                        "-Xlint:all,-processing", "-Werror", "-cp", os.pathsep.join(class_path), "-d", out,
                        *(os.path.join(tree, n) for n in sorted(names))], capture_output=True, text=True)
    if r.returncode != 0:
        refuse(f"{version} failed:\n{r.stdout}{r.stderr}")
    classes = {}
    for root, _, files in os.walk(out):
        for f in files:
            path = os.path.join(root, f)
            classes[os.path.relpath(path, out).replace(os.sep, "/")] = read(path)
    return classes


def check_classes(classes, pins):
    if sorted(classes) != sorted(pins):
        refuse(f"compiled {sorted(classes)}; pins.json names {sorted(pins)}")
    wrong = [f"{n} has sha256 {sha256(classes[n])}; pins.json pins {pins[n]}" for n in sorted(pins)
             if sha256(classes[n]) != pins[n]]
    if wrong:
        refuse("\n".join(wrong))


def replace_entries(official, out, classes):
    """Write the official jar with the named entries replaced. Every other entry is copied as the bytes it has in the
    archive (header, compressed data, time), in the same order. The replaced ones are stored, not compressed, so the
    result does not depend on a zlib version; they keep the official entry's time and attributes."""
    data = read(official)
    with zipfile.ZipFile(official) as z:
        infos = z.infolist()
        end = z.start_dir
        comment = z.comment
    if [i.header_offset for i in infos] != sorted(i.header_offset for i in infos) or infos[0].header_offset != 0:
        refuse("the official jar's entries are not in the order of its directory")
    starts = [i.header_offset for i in infos] + [end]
    body, directory = bytearray(), bytearray()
    for i, start, stop in zip(infos, starts, starts[1:]):
        name = i.filename.encode()
        y, mo, d, h, mi, s = i.date_time
        dos_time, dos_date = h << 11 | mi << 5 | s // 2, (y - 1980) << 9 | mo << 5 | d
        offset, flags, method, crc, packed, size = len(body), i.flag_bits, i.compress_type, i.CRC, i.compress_size, i.file_size
        if i.filename in classes:
            content = classes[i.filename]
            flags, method, crc, packed, size = flags & ~0x8, 0, zlib.crc32(content), len(content), len(content)
            body += struct.pack("<4s5H3I2H", b"PK\3\4", 20, flags, method, dos_time, dos_date, crc, packed, size,
                                len(name), 0) + name + content
        else:
            body += data[start:stop]
        directory += struct.pack("<4s4B4H3I5H2I", b"PK\1\2", i.create_version, i.create_system, i.extract_version,
                                 i.reserved, flags, method, dos_time, dos_date, crc, packed, size, len(name),
                                 len(i.extra), len(i.comment), i.volume, i.internal_attr, i.external_attr, offset)
        directory += name + i.extra + i.comment
    end_record = struct.pack("<4s4H2IH", b"PK\5\6", 0, 0, len(infos), len(infos), len(directory), len(body), len(comment))
    with open(out, "wb") as f:
        f.write(body + directory + end_record + comment)


def check_jar(official, built, pins):
    """Read both jars again: the same entries in the same order at the same times, and exactly the pinned ones differ."""
    with zipfile.ZipFile(official) as a, zipfile.ZipFile(built) as b:
        if b.testzip() is not None:
            refuse(f"entry {b.testzip()} is damaged")
        if [(i.filename, i.date_time) for i in a.infolist()] != [(i.filename, i.date_time) for i in b.infolist()]:
            refuse("the entries, their order or their times are not the official jar's")
        if len(set(b.namelist())) != len(b.namelist()):
            refuse("an entry is in the jar twice")
        changed = sorted(n for n in b.namelist() if a.read(n) != b.read(n))
        if changed != sorted(pins):
            refuse(f"changed entries are {changed}; pins.json names {sorted(pins)}")
        check_classes({n: b.read(n) for n in changed}, pins)
    return changed


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--inputs", required=True, help="a Maven repository that holds the official jars")
    p.add_argument("--repo", required=True, help="the Maven repository to write the result into")
    a = p.parse_args()
    pins = json.loads(read(os.path.join(HERE, "pins.json")))
    inputs = {}
    for name, i in pins["inputs"].items():
        inputs[name] = os.path.join(os.path.abspath(a.inputs), i["path"])
        pinned(inputs[name], i["sha256"], name)
    patch = os.path.join(HERE, pins["patch"]["path"])
    pinned(patch, pins["patch"]["sha256"], "patch")
    java_home = os.environ.get("JAVA_HOME") or refuse("set JAVA_HOME to a JDK 21")

    version, artifact = pins["version"], pins["artifact"]
    with tempfile.TemporaryDirectory() as work:
        work = os.path.realpath(work)
        tree = patched_sources(inputs["sources"], patch, pins["sources"], work)
        classes = compile_classes(java_home, tree, pins["sources"], [inputs["jar"], inputs["agrona"]], work)
        check_classes(classes, pins["classes"])
        built = os.path.join(work, "built.jar")
        replace_entries(inputs["jar"], built, classes)
        changed = check_jar(inputs["jar"], built, pins["classes"])
        pinned(built, pins["jar_sha256"], "the built jar")
        target = os.path.join(a.repo, *pins["group"].split("."), artifact, version)
        os.makedirs(target, exist_ok=True)
        shutil.copyfile(built, os.path.join(target, f"{artifact}-{version}.jar"))
        shutil.copyfile(os.path.join(HERE, "pom.xml"), os.path.join(target, f"{artifact}-{version}.pom"))
    for n in changed:
        print(f"{pins['classes'][n]}  {n}")
    print(f"{pins['jar_sha256']}  {target}/{artifact}-{version}.jar")


if __name__ == "__main__":
    main()
