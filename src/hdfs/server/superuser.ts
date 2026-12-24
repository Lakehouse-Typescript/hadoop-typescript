import { AccessControlException } from '../../common/fs/errors.js';
import type { HdfsNamespaceUser } from './namespace.js';

/** Allows an operation only to superusers, or to everybody if `dfs.permissions.enabled` is false. */
export function requireSuperuser(user: HdfsNamespaceUser): void {
  if (user.permissionsEnabled && !user.isSuperuser) {
    throw new AccessControlException(`Access denied for user ${user.name}. Superuser privilege is required`);
  }
}
