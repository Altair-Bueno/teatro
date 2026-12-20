//! Who may touch which keys of the cluster's etcd.
//!
//! Cloud silos and edge silos share one etcd but not one user. A cloud silo
//! may do anything within its cluster's keys. An edge silo may read the
//! directory, join it under its own name and host `DeviceApi` and
//! `SensorApi` grains, and nothing else: it cannot read or write the cloud's
//! stored grains, advertise or claim any other interface, or touch presence.

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::fmt::Write as _;

use cloud_to_things_api::DeviceApi;
use cloud_to_things_api::SensorApi;
use etcd_client::Client;
use etcd_client::Error;
use etcd_client::Permission;
use teatro::runtime::Fingerprint;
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
    /// The user of the edge silos.
    pub edge: Credentials,
    /// Every edge silo is named starting with this, and may join the cluster
    /// only under such a name, so that it cannot take a cloud silo's place.
    #[builder(into, default = String::from("edge-"))]
    pub edge_silos: String,
}

fn hex(text: &str) -> String {
    text.bytes().fold(String::new(), |mut hex, byte| {
        let _infallible = write!(hex, "{byte:02x}");
        hex
    })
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

    fn edge_permissions(&self) -> Vec<Permission> {
        let base = self.base();
        let silos = format!("{base}/silos/");
        let mut permissions = alloc::vec![
            Permission::read(silos.clone()).with_prefix(),
            Permission::read_write(format!("{silos}{}", hex(&self.edge_silos))).with_prefix(),
            Permission::read(format!("{base}/advertise/")).with_prefix(),
            Permission::read(format!("{base}/claims/")).with_prefix(),
        ];
        for interface in [
            Fingerprint::interface::<DeviceApi>().get(),
            Fingerprint::interface::<SensorApi>().get(),
        ] {
            for kind in ["advertise", "claims"] {
                permissions.push(
                    Permission::read_write(format!("{base}/{kind}/{interface:016x}/"))
                        .with_prefix(),
                );
            }
        }
        permissions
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
            (&self.edge, Some(self.edge_permissions())),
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
