//! Who may touch which keys of the cluster's etcd.
//!
//! Only cloud silos have a user, which may do anything within its cluster's
//! keys. Edge silos are no members of the cluster and hold no login.

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;

use etcd_client::Client;
use etcd_client::Error;
use etcd_client::Permission;
use teatro_etcd::Credentials;
use teatro_etcd::EtcdConfig;

/// The users and roles of a cluster's etcd.
#[derive(Debug, Clone, bon::Builder)]
pub struct Access {
    /// The etcd, prefix and cluster whose keys the roles cover.
    pub etcd: EtcdConfig,
    /// The user that administers etcd; etcd calls it `root`.
    pub root: Credentials,
    /// The user of the cloud silos.
    pub cloud: Credentials,
}

fn exists(error: &Error) -> bool {
    error.to_string().contains("already exists")
}

impl Access {
    fn base(&self) -> String {
        format!(
            "/{}/{}",
            self.etcd.prefix.trim_matches('/'),
            self.etcd.cluster.trim_matches('/')
        )
    }

    fn cloud_permissions(&self) -> Vec<Permission> {
        alloc::vec![Permission::read_write(format!("{}/", self.base())).with_prefix()]
    }

    /// Create the roles and users, then require authentication. Running it
    /// again resets the users' passwords and permissions. Once etcd requires
    /// authentication, `client` must be authenticated as the root user.
    ///
    /// # Errors
    ///
    /// When etcd refuses a step.
    pub async fn provision(&self, client: &mut Client) -> Result<(), Error> {
        let users = [
            (&self.root, None),
            (&self.cloud, Some(self.cloud_permissions())),
        ];
        for (credentials, permissions) in users {
            let (user, role) = (credentials.user(), credentials.user());
            match client.user_add(user, credentials.password(), None).await {
                Ok(_added) => {}
                Err(error) if exists(&error) => {
                    client
                        .user_change_password(user, credentials.password())
                        .await?;
                }
                Err(error) => return Err(error),
            }
            let Some(permissions) = permissions else {
                client.user_grant_role(user, "root").await?;
                continue;
            };
            match client.role_add(role).await {
                Ok(_added) => {}
                Err(error) if exists(&error) => {}
                Err(error) => return Err(error),
            }
            for permission in permissions {
                client.role_grant_permission(role, permission).await?;
            }
            client.user_grant_role(user, role).await?;
        }
        client.auth_enable().await?;
        Ok(())
    }
}
