# Aeron 1.54.3 with a changed consensus module

`com.openexchange:aeron-all:1.54.3-oe.1` is the official `io.aeron:aeron-all:1.54.3` jar with five class files
replaced. The members of the matching engine and of the core run on it. Clients and the media driver can stay on the
official Aeron 1.54.3: they speak the same protocol.

This is not an official Aeron release. It is not made or endorsed by the Aeron project. The licence is Aeron's, Apache 2.0;
`NOTICE` names the changed files, and each of them says in its header that it was modified.

## Why

The leader of 1.54.3 counts the position a member reports without looking at the leadership term it is from, see Aeron
issue 2338. This copy is for the time until an official release changes that; the engines then go back to it.

## What is changed

Three source files of the Java consensus module (`aeron-1.54.3.patch`):

- `ClusterMember`, `ConsensusModuleAgent`: up to which position the leader counts the log of another member.
- `Election`: which leadership term a member records, and until where, for the entries it copies from the leader.

Messages, file formats, settings and the public API are those of 1.54.3. `AeronVersion` still says 1.54.3, so the
version string does not tell the two apart: the sha256 of the changed classes does (`pins.json`).

## Never mix it with official members in one cluster

The rule by which entries count as committed belongs to the whole cluster. All members must apply the same one, so
every member of a cluster runs this jar or none does. There is no member-by-member change between the two, in either
direction: stop all members, then start all of them with the other build.

An engine package states the rule its members follow as the number `cluster-consensus`: 2 with this jar, 1 or no
number with the official one. A later change of the patch that must not run beside this one gets a new number.

## Build

Needs JDK 21, Python 3 and git. Nothing is downloaded: the official jars come from a local Maven repository.

```
mvn dependency:get -Dartifact=io.aeron:aeron-all:1.54.3
mvn dependency:get -Dartifact=io.aeron:aeron-all:1.54.3:jar:sources
mvn dependency:get -Dartifact=org.agrona:agrona:2.7.2
JAVA_HOME=<JDK 21> python3 -I aeron/build.py --inputs ~/.m2/repository --repo <Maven repository to write into>
JAVA_HOME=<JDK 21> AERON_INPUTS=~/.m2/repository python3 -I aeron/test_build.py
```

The script checks the inputs and the patch against `pins.json`, compiles the three files with `--release 17`, and
copies every other entry of the official jar byte for byte, in the same order and with the same times. It then reads the
result again: exactly the pinned entries differ, each with its pinned sha256, and the jar has its own. Two builds give
the same file. It is not a module of the cluster-kit build, and cluster-kit itself compiles against the official Aeron.

If a JDK compiles other bytes, the build stops. Find the reason before changing a pin.

## Go back

The engines go back by reverting the commit that took this artifact: that restores the official `io.aeron:aeron-all`
and removes `cluster-consensus` 2 with it. On a running cluster, stop all members before the first one starts with the
other build.
