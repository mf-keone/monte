from __future__ import annotations

import contextlib
import dataclasses
import io
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import tarfile
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from monte.deployment.hosts import HostDeployConfig
from monte.deployment.release_ship import (
    build_release_ship_plan,
    install_bundle_script,
    main,
)
from monte.deployment.services import DeploymentConfig

SERVICES = {
    "repo_path": "/srv/monte", "colo": "fal",
    "user": "monte",
    "group": "monte",
    "market_data_root": "/data/market_data",
    "catalog_root": "/data/catalog",
    "rclone_remote": "remote:bucket",
    "rclone_config_path": "/etc/monte/rclone.conf",
}


def _service_user_command(command: str) -> str:
    argv = shlex.split(command)
    if argv[:6] != ["sudo", "-u", "monte", "-H", "sh", "-c"] or len(argv) != 7:
        raise AssertionError(f"not run as monte: {command}")
    return argv[6]


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
        env={
            **os.environ,
            "GIT_AUTHOR_NAME": "t",
            "GIT_AUTHOR_EMAIL": "t@example.com",
            "GIT_COMMITTER_NAME": "t",
            "GIT_COMMITTER_EMAIL": "t@example.com",
        },
    ).stdout.strip()


class ReleaseShipPlanTests(unittest.TestCase):
    def test_builds_once_and_installs_on_each_target(self) -> None:
        services = DeploymentConfig.from_dict(SERVICES)
        build = HostDeployConfig.from_dict(
            {"host": "build.example", "ssh_args": ["-o", "BatchMode=yes"], "rust_toolchain": "1.95.0"}
        )
        targets = [
            # A config read from the control repo has its folder's alias.
            dataclasses.replace(
                HostDeployConfig.from_dict({"host": "prod-a.example", "ssh_port": 2222}),
                name="fal0",
            ),
            HostDeployConfig.from_dict(
                {"host": "prod-b.example", "ssh_user": "ops", "branch": "release"}
            ),
        ]

        plan = build_release_ship_plan(
            build_host=build,
            target_hosts=targets,
            services_config=services,
            local_bundle="/tmp/bundle.tar.gz",
            staging_token="test",
        )

        self.assertEqual(
            [(action.kind, action.description) for action in plan.actions],
            [
                ("ssh", "build and stage release binaries on build.example"),
                ("download", "download release bundle from build.example"),
                ("ssh", "create private staging directory on fal0 (prod-a.example)"),
                ("upload", "upload release bundle to fal0 (prod-a.example)"),
                ("ssh", "install release binaries on fal0 (prod-a.example)"),
                ("ssh", "create private staging directory on prod-b.example"),
                ("upload", "upload release bundle to prod-b.example"),
                ("ssh", "install release binaries on prod-b.example"),
            ],
        )
        build_ssh = plan.actions[0].argv
        self.assertEqual(build_ssh[:4], ("ssh", "-o", "BatchMode=yes", "root@build.example"))
        # Both the build and the bundle are the service user's, which owns
        # the checkout and its target/.
        build_part, bundle_part = build_ssh[-1].split(" && sudo -u monte", 1)
        build_inner = _service_user_command(build_part)
        self.assertIn("rustup default 1.95.0", build_inner)
        self.assertIn(
            "scripts/deployment/build-release.sh --pull --stage /srv/monte/target/ship-release",
            build_inner,
        )
        bundle_inner = _service_user_command("sudo -u monte" + bundle_part)
        self.assertIn(
            "tar -czf target/ship-release.tar.gz -C target/ship-release COMMIT bin",
            bundle_inner,
        )

        self.assertEqual(
            plan.actions[1].argv,
            (
                "scp", "-o", "BatchMode=yes",
                "root@build.example:/srv/monte/target/ship-release.tar.gz",
                "/tmp/bundle.tar.gz",
            ),
        )
        # The upload goes into an owner-only directory made fresh for it,
        # not a fixed path another account could create first.
        self.assertEqual(
            plan.actions[2].argv,
            ("ssh", "-p", "2222", "root@prod-a.example", "mkdir -m 0700 /tmp/monte-deploy-test"),
        )
        self.assertEqual(
            plan.actions[3].argv,
            (
                "scp", "-P", "2222", "/tmp/bundle.tar.gz",
                "root@prod-a.example:/tmp/monte-deploy-test/release.tar.gz",
            ),
        )
        install = plan.actions[4].argv
        self.assertEqual(install[:4], ("ssh", "-p", "2222", "root@prod-a.example"))
        self.assertTrue(
            install[-1].endswith("; status=$?; rm -rf /tmp/monte-deploy-test; exit $status")
        )
        # The service user cannot open the SSH user's directory, so it reads
        # the bundle on stdin.
        as_service_user, redirect = (
            install[-1].split("; status=$?", 1)[0].removeprefix("(").removesuffix(")")
            .rsplit(" < ", 1)
        )
        self.assertEqual(redirect, "/tmp/monte-deploy-test/release.tar.gz")
        self.assertEqual(
            _service_user_command(as_service_user),
            "cd /srv/monte && " + install_bundle_script("main"),
        )
        self.assertIn("tar -xzf - -C target/ship-incoming", install_bundle_script("main"))
        # A run that stops between upload and install still removes each.
        self.assertEqual(
            [(action.argv[-2], action.argv[-1]) for action in plan.cleanup],
            [
                ("root@prod-a.example", "rm -rf /tmp/monte-deploy-test"),
                ("ops@prod-b.example", "rm -rf /tmp/monte-deploy-test"),
            ],
        )
        self.assertEqual(plan.actions[7].argv[1], "ops@prod-b.example")
        # Each target checks the bundle against its own configured branch.
        self.assertEqual(
            _service_user_command(
                plan.actions[7].argv[-1].split("; status=$?", 1)[0]
                .removeprefix("(").removesuffix(")").rsplit(" < ", 1)[0]
            ),
            "cd /srv/monte && " + install_bundle_script("release"),
        )

    def test_requires_a_target_host(self) -> None:
        with self.assertRaisesRegex(ValueError, "target host"):
            build_release_ship_plan(
                build_host=HostDeployConfig.from_dict({"host": "build.example"}),
                target_hosts=[],
                services_config=DeploymentConfig.from_dict(SERVICES),
            )

    def test_packs_extension_commit_when_extension_manifest_is_set(self) -> None:
        services = DeploymentConfig.from_dict(SERVICES)
        build = HostDeployConfig.from_dict(
            {"host": "build.example", "extension_manifest": "/srv/ext/Cargo.toml"}
        )
        target = HostDeployConfig.from_dict({"host": "prod.example"})

        plan = build_release_ship_plan(
            build_host=build,
            target_hosts=[target],
            services_config=services,
            staging_token="test",
        )

        build_part, bundle_part = plan.actions[0].argv[-1].split(" && sudo -u monte", 1)
        self.assertIn("--extension-manifest /srv/ext/Cargo.toml", _service_user_command(build_part))
        bundle_inner = _service_user_command("sudo -u monte" + bundle_part)
        self.assertIn("EXTENSION_COMMIT", bundle_inner)

    def test_main_prints_plan_and_refuses_example_configs(self) -> None:
        with TemporaryDirectory() as tmp, patch.dict(os.environ, {"MONTE_CONTROL_REPO": tmp}):
            root = Path(tmp)
            (root / "services.json").write_text(json.dumps(SERVICES))
            (root / "build.json").write_text(json.dumps({"host": "build.example"}))
            (root / "prod.json").write_text(json.dumps({"host": "prod.example"}))
            (root / "example.json").write_text(json.dumps({"host": "203.0.113.10"}))
            common = ["--services-config", str(root / "services.json"), "--build-host-config", str(root / "build.json")]

            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(main([*common, "--host-config", str(root / "prod.json")]), 0)
            self.assertEqual(len(json.loads(out.getvalue())["actions"]), 5)

            with contextlib.redirect_stderr(io.StringIO()) as err, self.assertRaises(SystemExit):
                main([*common, "--host-config", str(root / "example.json")])
            self.assertIn("documentation address", err.getvalue())

            # Executing needs the configs committed in the control repo.
            with contextlib.redirect_stderr(io.StringIO()) as err, self.assertRaises(SystemExit):
                main([*common, "--host-config", str(root / "prod.json"), "--execute"])
            self.assertIn("is not a git repository with a commit", err.getvalue())

            with TemporaryDirectory() as other, patch.dict(os.environ, {"MONTE_CONTROL_REPO": other}):
                with contextlib.redirect_stderr(io.StringIO()) as err, self.assertRaises(SystemExit):
                    main([*common, "--host-config", str(root / "prod.json")])
                self.assertIn("is not in the control repo", err.getvalue())


@unittest.skipUnless(shutil.which("ldd"), "needs ldd")
class InstallBundleScriptTests(unittest.TestCase):
    """Run the install script against a real checkout and bundle."""

    def setUp(self) -> None:
        self._tmp = TemporaryDirectory()
        root = Path(self._tmp.name)
        self.origin = root / "origin"
        self.origin.mkdir()
        _git(self.origin, "init", "-q", "-b", "main")
        (self.origin / "file").write_text("one\n")
        _git(self.origin, "add", "file")
        _git(self.origin, "commit", "-qm", "one")
        self.first = _git(self.origin, "rev-parse", "HEAD")
        (self.origin / "file").write_text("two\n")
        _git(self.origin, "commit", "-qam", "two")
        self.second = _git(self.origin, "rev-parse", "HEAD")
        # Ahead of main at origin, but not on it.
        _git(self.origin, "checkout", "-qb", "feature")
        (self.origin / "file").write_text("feature\n")
        _git(self.origin, "commit", "-qam", "feature")
        self.feature = _git(self.origin, "rev-parse", "HEAD")
        _git(self.origin, "checkout", "-q", "main")

        self.checkout = root / "checkout"
        _git(root, "clone", "-q", str(self.origin), str(self.checkout))
        _git(self.checkout, "reset", "-q", "--hard", self.first)
        release = self.checkout / "target" / "release"
        release.mkdir(parents=True)
        (release / "monte_bot").write_text("old")
        (release / "untouched").write_text("keep")
        self.bundle = root / "bundle.tar.gz"
        self.fake_bin = root / "fake-bin"
        self.fake_bin.mkdir()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _write_bundle(self, commit: str, *, extension_commit: str | None = None) -> None:
        stage = Path(self._tmp.name) / "stage"
        (stage / "bin").mkdir(parents=True, exist_ok=True)
        (stage / "COMMIT").write_text(commit + "\n")
        if extension_commit is not None:
            (stage / "EXTENSION_COMMIT").write_text(extension_commit + "\n")
        # A real dynamic executable, so the real ldd resolves it.
        shutil.copy(shutil.which("true"), stage / "bin" / "monte_bot")
        with tarfile.open(self.bundle, "w:gz") as tar:
            tar.add(stage / "COMMIT", "COMMIT")
            if extension_commit is not None:
                tar.add(stage / "EXTENSION_COMMIT", "EXTENSION_COMMIT")
            tar.add(stage / "bin", "bin")

    def _install(self) -> subprocess.CompletedProcess[str]:
        # As the plan runs it: the bundle on stdin.
        with self.bundle.open("rb") as bundle:
            return subprocess.run(
                ["sh", "-c", install_bundle_script("main")],
                cwd=self.checkout,
                stdin=bundle,
                capture_output=True,
                text=True,
                env={**os.environ, "PATH": f"{self.fake_bin}:{os.environ['PATH']}"},
            )

    def _release(self, name: str) -> Path:
        return self.checkout / "target" / "release" / name

    def test_fast_forwards_and_renames_binaries_into_place(self) -> None:
        self._write_bundle(self.second)
        old_inode = self._release("monte_bot").stat().st_ino

        result = self._install()

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("installed release binaries for", result.stdout)
        self.assertNotIn("(extension ", result.stdout)
        self.assertEqual(_git(self.checkout, "rev-parse", "HEAD"), self.second)
        installed = self._release("monte_bot")
        self.assertEqual(installed.read_bytes(), Path(shutil.which("true")).read_bytes())
        self.assertNotEqual(installed.stat().st_ino, old_inode)
        self.assertEqual(self._release("untouched").read_text(), "keep")
        self.assertFalse((self.checkout / "target" / "ship-incoming").exists())

    def test_reports_extension_commit_when_present_in_bundle(self) -> None:
        self._write_bundle(
            self.second,
            extension_commit="90c580339ec9347c73d2268d2ab13fd041f64fcc",
        )

        result = self._install()

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("(extension 90c580339ec9)", result.stdout)

    def test_refuses_a_checkout_ahead_of_the_bundle(self) -> None:
        _git(self.checkout, "reset", "-q", "--hard", self.second)
        self._write_bundle(self.first)

        result = self._install()

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("ahead of the bundle", result.stderr)
        self.assertEqual(self._release("monte_bot").read_text(), "old")

    def test_refuses_a_bundle_not_on_the_hosts_branch(self) -> None:
        # A fast-forward to it would succeed: it is a descendant of main.
        self._write_bundle(self.feature)

        result = self._install()

        self.assertNotEqual(result.returncode, 0)
        self.assertIn(f"bundle commit {self.feature} is not on origin/main", result.stderr)
        self.assertEqual(_git(self.checkout, "rev-parse", "HEAD"), self.first)
        self.assertEqual(self._release("monte_bot").read_text(), "old")

    def test_refuses_a_checkout_on_another_branch(self) -> None:
        _git(self.checkout, "checkout", "-qb", "scratch")
        self._write_bundle(self.second)

        result = self._install()

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("checkout is not on branch main", result.stderr)
        self.assertEqual(_git(self.checkout, "rev-parse", "HEAD"), self.first)
        self.assertEqual(self._release("monte_bot").read_text(), "old")

    def test_refuses_a_binary_this_host_cannot_link(self) -> None:
        self._write_bundle(self.second)
        fake_ldd = self.fake_bin / "ldd"
        fake_ldd.write_text(
            "#!/bin/sh\necho \"/lib/libc.so.6: version \\`GLIBC_2.99' not found\"\n"
        )
        fake_ldd.chmod(0o755)

        result = self._install()

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("monte_bot cannot run on this host", result.stderr)
        self.assertIn("GLIBC_2.99", result.stderr)
        # Refused before the checkout or any binary changed.
        self.assertEqual(_git(self.checkout, "rev-parse", "HEAD"), self.first)
        self.assertEqual(self._release("monte_bot").read_text(), "old")


@unittest.skipIf(os.geteuid() == 0, "build-release.sh refuses root")
class BuildReleaseStageTests(unittest.TestCase):
    """Run build-release.sh's checkout check with a fake cargo."""

    def setUp(self) -> None:
        self._tmp = TemporaryDirectory()
        root = Path(self._tmp.name)
        self.repo = root / "repo"
        script = self.repo / "scripts" / "deployment" / "build-release.sh"
        script.parent.mkdir(parents=True)
        shutil.copy(
            Path(__file__).resolve().parents[1] / "scripts" / "deployment" / "build-release.sh",
            script,
        )
        (self.repo / "crates").mkdir()
        (self.repo / "crates" / "lib.rs").write_text("")
        (self.repo / "Cargo.toml").write_text("")
        (self.repo / "README.md").write_text("")
        _git(self.repo, "init", "-q", "-b", "main")
        _git(self.repo, "add", ".")
        _git(self.repo, "commit", "-qm", "init")
        self.home = root / "home"
        cargo = self.home / ".cargo" / "bin" / "cargo"
        cargo.parent.mkdir(parents=True)
        # Reports no artifacts, so a check that passes fails at staging.
        cargo.write_text("#!/bin/sh\nexit 0\n")
        cargo.chmod(0o755)
        self.script = script

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _stage(self, *extra_args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [str(self.script), *extra_args, "--stage", str(Path(self._tmp.name) / "stage")],
            capture_output=True,
            text=True,
            env={**os.environ, "HOME": str(self.home)},
        )

    def _make_extension_repo(self) -> Path:
        ext = Path(self._tmp.name) / "ext"
        (ext / "src").mkdir(parents=True)
        (ext / "src" / "lib.rs").write_text("")
        (ext / "Cargo.toml").write_text("[package]\nname = \"ext\"\n")
        (ext / "README.md").write_text("")
        _git(ext, "init", "-q", "-b", "main")
        _git(ext, "add", ".")
        _git(ext, "commit", "-qm", "ext init")
        return ext

    def test_refuses_an_untracked_file_binaries_are_built_from(self) -> None:
        (self.repo / "crates" / "scratch.rs").write_text("fn main() {}")

        result = self._stage()

        self.assertEqual(result.returncode, 1)
        self.assertIn("uncommitted changes", result.stderr)

    def test_refuses_a_tracked_change_anywhere(self) -> None:
        (self.repo / "README.md").write_text("changed")

        result = self._stage()

        self.assertEqual(result.returncode, 1)
        self.assertIn("uncommitted changes", result.stderr)

    def test_allows_an_untracked_file_outside_the_sources(self) -> None:
        (self.repo / "notes.txt").write_text("research")

        result = self._stage()

        self.assertNotIn("uncommitted changes", result.stderr)
        self.assertIn("cargo reported no binaries to stage", result.stderr)

    def test_refuses_dirty_extension_repo_when_staging(self) -> None:
        ext = self._make_extension_repo()
        (ext / "README.md").write_text("changed")

        result = self._stage("--extension-manifest", str(ext / "Cargo.toml"))

        self.assertEqual(result.returncode, 1)
        self.assertIn("extension checkout with uncommitted changes", result.stderr)

    def test_refuses_untracked_source_file_in_extension_repo_when_staging(self) -> None:
        ext = self._make_extension_repo()
        (ext / "src" / "scratch.rs").write_text("pub fn x() {}")

        result = self._stage("--extension-manifest", str(ext / "Cargo.toml"))

        self.assertEqual(result.returncode, 1)
        self.assertIn("extension checkout with uncommitted changes", result.stderr)

    def test_stages_extension_commit_and_logs_it(self) -> None:
        ext = self._make_extension_repo()
        (ext / "notes.txt").write_text("research")
        fake_bin = Path(self._tmp.name) / "fake_monte_bot"
        fake_bin.write_text("#!/bin/sh\nexit 0\n")
        fake_bin.chmod(0o755)
        cargo = self.home / ".cargo" / "bin" / "cargo"
        cargo.write_text(
            "#!/bin/sh\n"
            'for a in "$@"; do\n'
            '  if [ "$a" = "--message-format=json-render-diagnostics" ]; then\n'
            f'    echo \'{{"executable":"{fake_bin}"}}\'\n'
            "  fi\n"
            "done\n"
        )
        cargo.chmod(0o755)

        result = self._stage("--extension-manifest", str(ext / "Cargo.toml"))

        self.assertEqual(result.returncode, 0, result.stderr)
        stage_dir = Path(self._tmp.name) / "stage"
        self.assertEqual(
            (stage_dir / "COMMIT").read_text().strip(),
            _git(self.repo, "rev-parse", "HEAD"),
        )
        self.assertEqual(
            (stage_dir / "EXTENSION_COMMIT").read_text().strip(),
            _git(ext, "rev-parse", "HEAD"),
        )
        self.assertIn("built extension ", result.stdout)


if __name__ == "__main__":
    unittest.main()
