.PHONY: test fast full
test fast:
	mvn $(MVN_FLAGS) test -Dsurefire.excludesFile="$(CURDIR)/.github/fast.excludes"

full:
	mvn $(MVN_FLAGS) verify
