# -*- coding: utf-8 -*-

import time
from typing import Any

import pytest

import aerospike
from aerospike import exception as e

from .test_base_class import TestBaseClass

# Maps each constant's name to the privilege code the server uses for it.
BACKUP_RESTORE_PRIVILEGES: list[tuple[str, int]] = [
    ("PRIV_BACKUP_ADMIN", 5),
    ("PRIV_RESTORE_ADMIN", 6),
]
BACKUP_RESTORE_PRIVILEGE_NAMES: list[str] = [priv_name for priv_name, _ in BACKUP_RESTORE_PRIVILEGES]

# The info commands that skip_if_backup_restore_disabled() looks for in the "help" info command
BACKUP_RESTORE_COMMANDS: set[str] = {"backup", "restore"}


class TestBackupRestorePrivileges(object):
    """
    These privileges require server 8.2.1+. Server 8.2.1 disables backup and restore by default and only accepts the
    privileges when it is started with --preview backup-restore, so the tests that send them to the server skip if
    backup and restore are disabled.
    """

    config = TestBaseClass.get_connection_config()

    pytestmark = pytest.mark.skipif(
        not TestBaseClass.auth_in_use(), reason="No user specified, may be not secured cluster."
    )

    ROLE_NAME: str = "backup-restore-priv-test"
    # The server doesn't create a role without privileges and removes a role when its last privilege is revoked, so the
    # role needs a privilege other than the one under test. Codes below PRIV_READ are global.
    BASE_PRIVILEGE_CODE: int = aerospike.PRIV_USER_ADMIN

    def setup_method(self, method: Any) -> None:
        self.client = aerospike.client(self.config)
        self.drop_role_if_exists()

    def teardown_method(self, method: Any) -> None:
        self.drop_role_if_exists()
        self.client.close()

    def drop_role_if_exists(self) -> None:
        try:
            self.client.admin_drop_role(self.ROLE_NAME)
            time.sleep(1)
        except e.InvalidRole:
            pass  # we are good, no such role exists

    def skip_if_backup_restore_disabled(self) -> None:
        # The "help" info command isn't in the public info command reference. It returns the names of the info
        # commands this node accepts, separated by semicolons, and needs no permission. The node leaves out commands
        # whose feature is disabled, so it only lists the backup and restore commands if the node was started with
        # --preview backup-restore. It also leaves out enterprise-only commands on community builds.
        help_responses = self.client.info_all("help")
        for error, response in help_responses.values():
            assert error is None
            command_list = response.strip().split(";")
            listed_commands = set(command_list)
            if not BACKUP_RESTORE_COMMANDS.issubset(listed_commands):
                pytest.skip(reason="Backup and restore are disabled. Start the server with --preview backup-restore")

    @pytest.mark.usefixtures("skip_if_server_older_than_8_2_1")
    @pytest.mark.parametrize("priv_name, priv_code", BACKUP_RESTORE_PRIVILEGES)
    def test_create_role_positive(self, priv_name: str, priv_code: int) -> None:
        self.skip_if_backup_restore_disabled()

        priv_constant = getattr(aerospike, priv_name)
        self.client.admin_create_role(self.ROLE_NAME, [{"code": priv_constant}])
        time.sleep(1)

        # The server must see the code we expect, not just whatever the constant happens to be
        expected_privileges = [{"code": priv_code, "ns": "", "set": ""}]
        role = self.client.admin_get_role(self.ROLE_NAME)
        assert role == {"privileges": expected_privileges, "whitelist": [], "read_quota": 0, "write_quota": 0}

    @pytest.mark.usefixtures("skip_if_server_older_than_8_2_1")
    @pytest.mark.parametrize("priv_name, priv_code", BACKUP_RESTORE_PRIVILEGES)
    def test_grant_and_revoke_privileges_positive(self, priv_name: str, priv_code: int) -> None:
        self.skip_if_backup_restore_disabled()

        priv_constant = getattr(aerospike, priv_name)
        self.client.admin_create_role(self.ROLE_NAME, [{"code": self.BASE_PRIVILEGE_CODE}])
        time.sleep(1)

        status = self.client.admin_grant_privileges(self.ROLE_NAME, [{"code": priv_constant}])
        assert status == 0
        time.sleep(1)

        # admin_get_role() always returns "ns" and "set", which are empty for global privileges
        base_privilege = {"code": self.BASE_PRIVILEGE_CODE, "ns": "", "set": ""}
        granted_privilege = {"code": priv_code, "ns": "", "set": ""}
        role = self.client.admin_get_role(self.ROLE_NAME)
        privileges = role["privileges"]
        # The docs don't promise an order for the privileges in a role dict
        assert len(privileges) == 2
        assert base_privilege in privileges
        assert granted_privilege in privileges

        status = self.client.admin_revoke_privileges(self.ROLE_NAME, [{"code": priv_constant}])
        assert status == 0
        time.sleep(1)

        role = self.client.admin_get_role(self.ROLE_NAME)
        assert role["privileges"] == [base_privilege]

    @pytest.mark.parametrize("priv_name", BACKUP_RESTORE_PRIVILEGE_NAMES)
    @pytest.mark.parametrize(
        "scope",
        [
            pytest.param({"ns": "test"}, id="ns"),
            pytest.param({"set": "demo"}, id="set"),
        ],
    )
    def test_grant_privilege_with_scope_negative(self, priv_name: str, scope: dict[str, str]) -> None:
        # The client rejects this before it reaches the server, so this doesn't depend on the server's version or on
        # the role existing
        priv_constant = getattr(aerospike, priv_name)
        with pytest.raises(e.ParamError, match="namespace/set scope which is invalid"):
            self.client.admin_grant_privileges(self.ROLE_NAME, [{"code": priv_constant, **scope}])
