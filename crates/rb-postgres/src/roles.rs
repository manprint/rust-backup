//! Roles of the plan that already exist on the destination.
//!
//! Roles are cluster-wide, so a restore meets roles it did not create — the
//! cluster's own bootstrap superuser first of all. A container started with
//! `POSTGRES_USER=odoo` has an `odoo` role holding every attribute, while the
//! source's `odoo` usually holds fewer (`createuser -s` leaves out
//! `REPLICATION` and `BYPASSRLS`). `CREATE ROLE` cannot touch a role that
//! exists, and leaving it as the destination had it made the catalog read-back
//! fail after the whole transfer.
//!
//! So the restore reads every role of the plan that exists ([`probe`]) and
//! gives it the source's attributes, settings, comment and memberships
//! ([`reconcile`], [`apply`]) — except what would leave the cluster unusable:
//!
//! * the account running the restore and the cluster's bootstrap superuser
//!   keep `SUPERUSER` and `LOGIN`, and refuse an expiry (`VALID UNTIL`) the
//!   source would add: the restore would lose its privileges halfway, and a
//!   container whose only administrator it is would be left without one
//!   (PostgreSQL 16+ refuses to demote the bootstrap superuser; older majors
//!   do it);
//! * an account running the restore without `SUPERUSER` also keeps what the
//!   restore relies on: `CREATEDB`, `CREATEROLE`, `INHERIT`, `BYPASSRLS`, no
//!   connection limit, and its memberships.
//!
//! Each of those — and every change the server refuses, and anything a role
//! that existed still differs in once the changes ran — is kept as the
//! destination has it and becomes a named deviation ([`Kept`]): logged as a
//! warning, accepted by the catalog read-back for exactly that field
//! ([`accept_kept`]) and reported on the `RESTORE VERIFIED` line. A role the
//! restore *created* gets no such leniency: it must read back exactly as the
//! source has it. Passwords are never touched.

use std::collections::{BTreeMap, HashMap};

use tokio_postgres::Client;

use rb_core::error::{BackupError, Phase, Result};

use crate::ddl::{
    alter_role_settings, comment_on, create_role, grant_membership, quote_ident, quote_literal,
};
use crate::model::{PgMembership, PgPlanPayload, PgRole};

/// A role attribute `ALTER ROLE … WITH` sets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Attribute {
    Superuser,
    Createdb,
    Createrole,
    Inherit,
    Login,
    Replication,
    Bypassrls,
    ConnectionLimit,
    ValidUntil,
}

impl Attribute {
    pub const ALL: [Attribute; 9] = [
        Attribute::Superuser,
        Attribute::Createdb,
        Attribute::Createrole,
        Attribute::Inherit,
        Attribute::Login,
        Attribute::Replication,
        Attribute::Bypassrls,
        Attribute::ConnectionLimit,
        Attribute::ValidUntil,
    ];

    /// The `ALTER ROLE … WITH` option that gives a role `role`'s value.
    pub fn option(self, role: &PgRole) -> String {
        let flag = |on: bool, word: &str| {
            if on {
                word.to_string()
            } else {
                format!("NO{word}")
            }
        };
        match self {
            Attribute::Superuser => flag(role.superuser, "SUPERUSER"),
            Attribute::Createdb => flag(role.createdb, "CREATEDB"),
            Attribute::Createrole => flag(role.createrole, "CREATEROLE"),
            Attribute::Inherit => flag(role.inherit, "INHERIT"),
            Attribute::Login => flag(role.login, "LOGIN"),
            Attribute::Replication => flag(role.replication, "REPLICATION"),
            Attribute::Bypassrls => flag(role.bypassrls, "BYPASSRLS"),
            Attribute::ConnectionLimit => format!("CONNECTION LIMIT {}", role.connlimit),
            // `ALTER ROLE` cannot clear an expiry; `infinity` means the same.
            Attribute::ValidUntil => format!(
                "VALID UNTIL {}",
                quote_literal(expiry(role).unwrap_or("infinity"))
            ),
        }
    }

    /// The value as the operator reads it.
    fn describe(self, role: &PgRole) -> String {
        match self {
            Attribute::ConnectionLimit if role.connlimit < 0 => "no CONNECTION LIMIT".to_string(),
            Attribute::ValidUntil if expiry(role).is_none() => "no VALID UNTIL".to_string(),
            _ => self.option(role),
        }
    }

    pub fn differs(self, a: &PgRole, b: &PgRole) -> bool {
        match self {
            Attribute::Superuser => a.superuser != b.superuser,
            Attribute::Createdb => a.createdb != b.createdb,
            Attribute::Createrole => a.createrole != b.createrole,
            Attribute::Inherit => a.inherit != b.inherit,
            Attribute::Login => a.login != b.login,
            Attribute::Replication => a.replication != b.replication,
            Attribute::Bypassrls => a.bypassrls != b.bypassrls,
            Attribute::ConnectionLimit => a.connlimit != b.connlimit,
            Attribute::ValidUntil => expiry(a) != expiry(b),
        }
    }

    fn copy(self, from: &PgRole, to: &mut PgRole) {
        match self {
            Attribute::Superuser => to.superuser = from.superuser,
            Attribute::Createdb => to.createdb = from.createdb,
            Attribute::Createrole => to.createrole = from.createrole,
            Attribute::Inherit => to.inherit = from.inherit,
            Attribute::Login => to.login = from.login,
            Attribute::Replication => to.replication = from.replication,
            Attribute::Bypassrls => to.bypassrls = from.bypassrls,
            Attribute::ConnectionLimit => to.connlimit = from.connlimit,
            Attribute::ValidUntil => to.valid_until = from.valid_until.clone(),
        }
    }
}

/// A role's expiry; `infinity` — what `ALTER ROLE` sets to clear one — is
/// none.
fn expiry(role: &PgRole) -> Option<&str> {
    role.valid_until
        .as_deref()
        .filter(|until| *until != "infinity")
}

/// What of a role the destination keeps as it has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeptField {
    Attribute { role: String, attribute: Attribute },
    Settings { role: String },
    Comment { role: String },
    Membership { role: String, member: String },
}

/// A field of a role that existed before the restore, left as the destination
/// has it, and why. The catalog read-back accepts exactly that field and
/// reports `message` as a deviation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kept {
    pub field: KeptField,
    pub message: String,
}

impl Kept {
    fn new(field: KeptField, what: String, why: &str) -> Kept {
        Kept {
            field,
            message: format!("{what}: {why}"),
        }
    }
}

/// A role of the plan as the destination has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExistingRole {
    pub role: PgRole,
    /// The cluster's bootstrap superuser (OID 10): the role `initdb` creates,
    /// named after `POSTGRES_USER` in the official container images.
    pub bootstrap: bool,
}

/// A membership among the plan's roles as the destination has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantedMembership {
    pub membership: PgMembership,
    /// PostgreSQL 16+: who granted it. A grant is one row per grantor there,
    /// and `REVOKE` must name the grantor of a row it did not make.
    pub grantor: Option<String>,
}

/// The destination's side of the plan's roles, read before anything changes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DestinationRoles {
    /// The account the restore connects as.
    pub current_user: String,
    /// Whether that account is a superuser.
    pub current_is_super: bool,
    /// Who the server records as the grantor of what the restore grants: the
    /// bootstrap superuser for any superuser, the account itself otherwise.
    pub grantor: String,
    /// The destination server's major.
    pub major: u32,
    /// The plan's roles that already exist, by name.
    pub existing: BTreeMap<String, ExistingRole>,
    /// Memberships among the plan's roles that already exist.
    pub memberships: Vec<GrantedMembership>,
}

impl DestinationRoles {
    /// Who a role is to the cluster, when it matters.
    fn who(&self, existing: &ExistingRole) -> Option<&'static str> {
        let running = existing.role.name == self.current_user;
        match (running, existing.bootstrap) {
            (true, true) => {
                Some("the account running the restore and the cluster's bootstrap superuser")
            }
            (true, false) => Some("the account running the restore"),
            (false, true) => Some("the cluster's bootstrap superuser"),
            (false, false) => None,
        }
    }

    /// The account running the restore relies on this role's membership,
    /// because it is that account and holds no `SUPERUSER`.
    fn relies_on_membership(&self, member: &str) -> bool {
        member == self.current_user && !self.current_is_super
    }
}

/// Read the plan's roles the destination already has.
pub async fn probe(
    client: &Client,
    payload: &PgPlanPayload,
    major: u32,
    phase: Phase,
) -> Result<DestinationRoles> {
    let names: Vec<String> = payload.roles.iter().map(|r| r.name.clone()).collect();
    let me = client
        .query_one(
            "SELECT current_user::text, r.rolsuper, \
                    (SELECT b.rolname::text FROM pg_catalog.pg_roles b WHERE b.oid = 10) \
             FROM pg_catalog.pg_roles r WHERE r.rolname = current_user",
            &[],
        )
        .await
        .map_err(|e| BackupError::phase_src(phase, "read the restoring account", e))?;
    let rows = client
        .query(
            "SELECT r.rolname::text, r.rolsuper, r.rolcreatedb, r.rolcreaterole, \
                    r.rolinherit, r.rolcanlogin, r.rolreplication, r.rolbypassrls, \
                    r.rolconnlimit, r.rolvaliduntil::text, r.rolconfig, \
                    pg_catalog.shobj_description(r.oid, 'pg_authid')::text, \
                    r.oid = 10 \
             FROM pg_catalog.pg_roles r WHERE r.rolname = ANY($1)",
            &[&names],
        )
        .await
        .map_err(|e| BackupError::phase_src(phase, "read the roles that already exist", e))?;
    let existing = rows
        .iter()
        .map(|r| {
            let role = PgRole {
                name: r.get(0),
                superuser: r.get(1),
                createdb: r.get(2),
                createrole: r.get(3),
                inherit: r.get(4),
                login: r.get(5),
                replication: r.get(6),
                bypassrls: r.get(7),
                connlimit: r.get(8),
                valid_until: r.get(9),
                config: r.get::<_, Option<Vec<String>>>(10).unwrap_or_default(),
                comment: r.get(11),
            };
            (
                role.name.clone(),
                ExistingRole {
                    role,
                    bootstrap: r.get(12),
                },
            )
        })
        .collect();
    let grantor = if major >= 16 {
        "pg_catalog.pg_get_userbyid(am.grantor)::text"
    } else {
        "NULL::text"
    };
    let sql = format!(
        "SELECT g.rolname::text, m.rolname::text, am.admin_option, {}, {grantor} \
         FROM pg_catalog.pg_auth_members am \
         JOIN pg_catalog.pg_roles g ON g.oid = am.roleid \
         JOIN pg_catalog.pg_roles m ON m.oid = am.member \
         WHERE g.rolname = ANY($1) AND m.rolname = ANY($1) \
         ORDER BY 1, 2",
        crate::introspect::membership_options_projection(major)
    );
    let memberships = client
        .query(&sql, &[&names])
        .await
        .map_err(|e| BackupError::phase_src(phase, "read the memberships that already exist", e))?
        .iter()
        .map(|r| GrantedMembership {
            membership: PgMembership {
                role: r.get(0),
                member: r.get(1),
                admin_option: r.get(2),
                inherit_option: r.get(3),
                set_option: r.get(4),
            },
            grantor: r.get(5),
        })
        .collect();
    let current_user: String = me.get(0);
    let current_is_super: bool = me.get(1);
    let grantor = if current_is_super {
        me.get::<_, Option<String>>(2)
            .unwrap_or_else(|| current_user.clone())
    } else {
        current_user.clone()
    };
    Ok(DestinationRoles {
        current_user,
        current_is_super,
        grantor,
        major,
        existing,
        memberships,
    })
}

/// One statement of the role phase.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Step {
    pub sql: String,
    /// `Some`: the statement changes something the destination already had,
    /// and a refusal keeps that as it is. `None`: a refusal fails the restore,
    /// like any other DDL.
    pub keeps: Option<Kept>,
}

/// The role phase of a restore against what the destination already has.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RolePlan {
    pub steps: Vec<Step>,
    /// Left as the destination has it on purpose, before anything runs.
    pub kept: Vec<Kept>,
    /// Per role that exists, what the restore changes on it (preflight).
    pub changes: BTreeMap<String, Vec<String>>,
    /// Roles the restore creates.
    pub created: usize,
}

impl RolePlan {
    fn change(&mut self, role: &str, what: String) {
        self.changes.entry(role.to_string()).or_default().push(what);
    }

    fn keep(&mut self, kept: Kept) {
        if !self.kept.iter().any(|k| k.field == kept.field) {
            self.kept.push(kept);
        }
    }
}

/// The statements that give the plan's roles the source's state on this
/// destination, and what is deliberately left as the destination has it.
/// With no role existing it is exactly what a fresh cluster gets.
pub fn reconcile(payload: &PgPlanPayload, dest: &DestinationRoles) -> Result<RolePlan> {
    let mut plan = RolePlan::default();

    for role in &payload.roles {
        if !dest.existing.contains_key(&role.name) {
            plan.created += 1;
            plan.steps.push(Step {
                sql: create_role(role),
                keeps: None,
            });
        }
    }

    for role in &payload.roles {
        let Some(have) = dest.existing.get(&role.name) else {
            continue;
        };
        for attribute in Attribute::ALL {
            if !attribute.differs(role, &have.role) {
                continue;
            }
            let field = KeptField::Attribute {
                role: role.name.clone(),
                attribute,
            };
            let what = format!(
                "role {} keeps {} (source: {})",
                quote_ident(&role.name),
                attribute.describe(&have.role),
                attribute.describe(role)
            );
            if let Some(why) = guard(attribute, role, have, dest) {
                plan.keep(Kept::new(field, what, &why));
                continue;
            }
            plan.change(&role.name, attribute.describe(role));
            plan.steps.push(Step {
                sql: format!(
                    "ALTER ROLE {} WITH {};",
                    quote_ident(&role.name),
                    attribute.option(role)
                ),
                keeps: Some(Kept::new(field, what, "")),
            });
        }
    }

    for role in &payload.roles {
        match dest.existing.get(&role.name) {
            None => plan.steps.extend(
                alter_role_settings(role)?
                    .into_iter()
                    .map(|sql| Step { sql, keeps: None }),
            ),
            Some(have) if have.role.config != role.config => {
                let kept = Kept::new(
                    KeptField::Settings {
                        role: role.name.clone(),
                    },
                    format!(
                        "role {} keeps its own settings ({}) (source: {})",
                        quote_ident(&role.name),
                        setting_names(&have.role.config),
                        setting_names(&role.config)
                    ),
                    "",
                );
                plan.change(
                    &role.name,
                    format!("settings ({})", setting_names(&role.config)),
                );
                plan.steps.push(Step {
                    sql: format!("ALTER ROLE {} RESET ALL;", quote_ident(&role.name)),
                    keeps: Some(kept.clone()),
                });
                for sql in alter_role_settings(role)? {
                    plan.steps.push(Step {
                        sql,
                        keeps: Some(kept.clone()),
                    });
                }
            }
            Some(_) => {}
        }
    }

    for role in &payload.roles {
        match dest.existing.get(&role.name) {
            None => {
                if let Some(comment) = &role.comment {
                    plan.steps.push(Step {
                        sql: comment_on("ROLE", &quote_ident(&role.name), comment),
                        keeps: None,
                    });
                }
            }
            Some(have) if have.role.comment != role.comment => {
                let sql = match &role.comment {
                    Some(comment) => comment_on("ROLE", &quote_ident(&role.name), comment),
                    None => format!("COMMENT ON ROLE {} IS NULL;", quote_ident(&role.name)),
                };
                plan.change(&role.name, "comment".to_string());
                plan.steps.push(Step {
                    sql,
                    keeps: Some(Kept::new(
                        KeptField::Comment {
                            role: role.name.clone(),
                        },
                        format!(
                            "role {} keeps its own comment (source: {})",
                            quote_ident(&role.name),
                            if role.comment.is_some() {
                                "another one"
                            } else {
                                "none"
                            }
                        ),
                        "",
                    )),
                });
            }
            Some(_) => {}
        }
    }

    reconcile_memberships(payload, dest, &mut plan);
    Ok(plan)
}

/// Revoke what the destination grants among the plan's roles and the source
/// does not; grant, or adjust, what the source does.
fn reconcile_memberships(payload: &PgPlanPayload, dest: &DestinationRoles, plan: &mut RolePlan) {
    let roles: HashMap<&str, &PgRole> = payload
        .roles
        .iter()
        .map(|role| (role.name.as_str(), role))
        .collect();
    let wanted = wanted_memberships(payload, dest.major);
    let granted = granted_by_pair(&dest.memberships);
    let field = |role: &str, member: &str| KeptField::Membership {
        role: role.to_string(),
        member: member.to_string(),
    };

    for ((role, member), rows) in &granted {
        if wanted.contains_key(&(role.as_str(), member.as_str())) {
            continue;
        }
        let what = format!(
            "role {} keeps its membership in {} (source: none)",
            quote_ident(member),
            quote_ident(role)
        );
        if dest.relies_on_membership(member) {
            plan.keep(Kept::new(
                field(role, member),
                what,
                "it is the account running the restore, which is not a superuser and may rely on it",
            ));
            continue;
        }
        plan.change(member, format!("no membership in {}", quote_ident(role)));
        for row in rows {
            plan.steps.push(Step {
                sql: revoke(role, member, row.grantor.as_deref(), false),
                keeps: Some(Kept::new(field(role, member), what.clone(), "")),
            });
        }
    }

    for membership in &payload.memberships {
        let (role, member) = (membership.role.as_str(), membership.member.as_str());
        let existed = dest.existing.contains_key(role) && dest.existing.contains_key(member);
        let want = effective(membership, &roles, dest.major);
        let Some(rows) = granted.get(&(role.to_string(), member.to_string())) else {
            plan.steps.push(Step {
                sql: grant_membership(membership),
                keeps: existed.then(|| {
                    Kept::new(
                        field(role, member),
                        format!(
                            "role {} is not a member of {} (source: {})",
                            quote_ident(member),
                            quote_ident(role),
                            describe_grant(Some(&want))
                        ),
                        "",
                    )
                }),
            });
            if existed {
                plan.change(member, format!("membership in {}", quote_ident(role)));
            }
            continue;
        };
        let have: Vec<&PgMembership> = rows.iter().map(|row| &row.membership).collect();
        let wanted_rows = wanted
            .get(&(role, member))
            .map(Vec::as_slice)
            .unwrap_or_default();
        if same_grants(&have, wanted_rows) {
            continue;
        }
        let what = format!(
            "role {} keeps its membership in {} as {} (source: {})",
            quote_ident(member),
            quote_ident(role),
            describe_grant(have.first().copied()),
            describe_grant(Some(&want))
        );
        let admin = have.iter().any(|m| m.admin_option);
        let reduces = (admin && !want.admin_option)
            || have
                .iter()
                .any(|m| m.inherit_option == Some(true) && want.inherit_option == Some(false))
            || have
                .iter()
                .any(|m| m.set_option == Some(true) && want.set_option == Some(false));
        if reduces && dest.relies_on_membership(member) {
            plan.keep(Kept::new(
                field(role, member),
                what,
                "it is the account running the restore, which is not a superuser and may rely on it",
            ));
            continue;
        }
        plan.change(
            member,
            format!(
                "membership in {} as {}",
                quote_ident(role),
                describe_grant(Some(&want))
            ),
        );
        let keeps = || Some(Kept::new(field(role, member), what.clone(), ""));
        if dest.major >= 16 {
            // A grant is one row per grantor. The restore's own row takes the
            // source's options in place: `REVOKE ADMIN OPTION` would refuse
            // ("dependent privileges exist") as soon as the grantor is the
            // member itself, which is what a superuser's grant to the
            // bootstrap superuser is. Any other row that differs goes.
            let same = |m: &PgMembership| {
                m.admin_option == want.admin_option
                    && m.inherit_option == want.inherit_option
                    && m.set_option == want.set_option
            };
            let matching = rows.iter().any(|row| same(&row.membership));
            for row in rows.iter().filter(|row| !same(&row.membership)) {
                let ours = row.grantor.as_deref() == Some(dest.grantor.as_str());
                if matching || !ours {
                    plan.steps.push(Step {
                        sql: revoke(role, member, row.grantor.as_deref(), false),
                        keeps: keeps(),
                    });
                }
            }
            if !matching {
                plan.steps.push(Step {
                    sql: grant_with_every_option(&want),
                    keeps: keeps(),
                });
            }
            continue;
        }
        if admin && !want.admin_option {
            plan.steps.push(Step {
                sql: revoke(role, member, None, true),
                keeps: keeps(),
            });
        }
        if want.admin_option && !admin {
            plan.steps.push(Step {
                sql: grant_membership(&want),
                keeps: keeps(),
            });
        }
    }
}

/// PostgreSQL 16+: `GRANT … WITH ADMIN x, INHERIT y, SET z`, every option
/// spelled out, so the grant the restore's grantor already holds is updated
/// in place to exactly these.
fn grant_with_every_option(membership: &PgMembership) -> String {
    let sql_bool = |value: bool| if value { "TRUE" } else { "FALSE" };
    format!(
        "GRANT {} TO {} WITH ADMIN {}, INHERIT {}, SET {};",
        quote_ident(&membership.role),
        quote_ident(&membership.member),
        sql_bool(membership.admin_option),
        sql_bool(membership.inherit_option.unwrap_or(true)),
        sql_bool(membership.set_option.unwrap_or(true)),
    )
}

/// The source's memberships as this destination records them: from 16 on,
/// a grant without options (a source older than 16) is recorded with the
/// defaults that keep its meaning — `INHERIT` from the member's attribute,
/// `SET TRUE`.
fn effective(
    membership: &PgMembership,
    roles: &HashMap<&str, &PgRole>,
    major: u32,
) -> PgMembership {
    let mut want = membership.clone();
    if major >= 16 {
        let inherit = roles
            .get(membership.member.as_str())
            .is_none_or(|member| member.inherit);
        want.inherit_option = Some(membership.inherit_option.unwrap_or(inherit));
        want.set_option = Some(membership.set_option.unwrap_or(true));
    } else {
        want.inherit_option = None;
        want.set_option = None;
    }
    want
}

fn wanted_memberships(
    payload: &PgPlanPayload,
    major: u32,
) -> BTreeMap<(&str, &str), Vec<PgMembership>> {
    let roles: HashMap<&str, &PgRole> = payload
        .roles
        .iter()
        .map(|role| (role.name.as_str(), role))
        .collect();
    let mut wanted: BTreeMap<(&str, &str), Vec<PgMembership>> = BTreeMap::new();
    for membership in &payload.memberships {
        wanted
            .entry((membership.role.as_str(), membership.member.as_str()))
            .or_default()
            .push(effective(membership, &roles, major));
    }
    wanted
}

fn granted_by_pair(
    granted: &[GrantedMembership],
) -> BTreeMap<(String, String), Vec<&GrantedMembership>> {
    let mut pairs: BTreeMap<(String, String), Vec<&GrantedMembership>> = BTreeMap::new();
    for row in granted {
        pairs
            .entry((row.membership.role.clone(), row.membership.member.clone()))
            .or_default()
            .push(row);
    }
    pairs
}

/// Whether two lists of grants of one pair hold the same options, in any
/// order.
fn same_grants(have: &[&PgMembership], want: &[PgMembership]) -> bool {
    let key = |m: &PgMembership| (m.admin_option, m.inherit_option, m.set_option);
    let mut have: Vec<_> = have.iter().map(|m| key(m)).collect();
    let mut want: Vec<_> = want.iter().map(key).collect();
    have.sort_unstable();
    want.sort_unstable();
    have == want
}

fn describe_grant(membership: Option<&PgMembership>) -> String {
    let Some(membership) = membership else {
        return "none".to_string();
    };
    let mut options = Vec::new();
    if membership.admin_option {
        options.push("ADMIN OPTION".to_string());
    }
    let sql_bool = |value: bool| if value { "TRUE" } else { "FALSE" };
    if let Some(inherit) = membership.inherit_option {
        options.push(format!("INHERIT {}", sql_bool(inherit)));
    }
    if let Some(set) = membership.set_option {
        options.push(format!("SET {}", sql_bool(set)));
    }
    if options.is_empty() {
        "granted".to_string()
    } else {
        format!("granted WITH {}", options.join(", "))
    }
}

/// `REVOKE [ADMIN OPTION FOR] role FROM member [GRANTED BY grantor];`
fn revoke(role: &str, member: &str, grantor: Option<&str>, admin_only: bool) -> String {
    format!(
        "REVOKE {}{} FROM {}{};",
        if admin_only { "ADMIN OPTION FOR " } else { "" },
        quote_ident(role),
        quote_ident(member),
        grantor
            .map(|grantor| format!(" GRANTED BY {}", quote_ident(grantor)))
            .unwrap_or_default()
    )
}

/// The names of a role's settings, never their values.
fn setting_names(config: &[String]) -> String {
    if config.is_empty() {
        return "none".to_string();
    }
    config
        .iter()
        .map(|kv| kv.split_once('=').map_or(kv.as_str(), |(name, _)| name))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Why an attribute of a role that exists must stay as the destination has
/// it, or `None` when the source's value can be given.
fn guard(
    attribute: Attribute,
    want: &PgRole,
    have: &ExistingRole,
    dest: &DestinationRoles,
) -> Option<String> {
    let who = dest.who(have);
    let restoring = have.role.name == dest.current_user;
    // An account running the restore without SUPERUSER works with exactly
    // the attributes it has.
    let relies = restoring && !dest.current_is_super;
    let relied_on = || {
        format!(
            "it is the account running the restore, which is not a superuser and needs {}",
            attribute.describe(&have.role)
        )
    };
    match attribute {
        Attribute::Superuser if !want.superuser => who.map(|who| {
            format!(
                "it is {who}, which must stay a superuser — the restore would lose its \
                 privileges halfway, or the cluster its administrator"
            )
        }),
        Attribute::Login if !want.login => {
            who.map(|who| format!("it is {who}: NOLOGIN would lock it out of the cluster"))
        }
        Attribute::ValidUntil if expiry(want).is_some() => {
            who.map(|who| format!("it is {who}: the source's expiry would end its password logins"))
        }
        Attribute::Createdb if !want.createdb && relies => Some(relied_on()),
        Attribute::Createrole if !want.createrole && relies => Some(relied_on()),
        Attribute::Inherit if !want.inherit && relies => Some(relied_on()),
        Attribute::Bypassrls if !want.bypassrls && relies => Some(relied_on()),
        Attribute::ConnectionLimit if want.connlimit >= 0 && relies => Some(format!(
            "it is the account running the restore, which is not a superuser: {} could \
             refuse the restore's own connections",
            attribute.describe(want)
        )),
        _ => None,
    }
}

/// Run the role phase. Returns what was left as the destination has it: the
/// plan's deliberate exceptions, every change the server refused, and
/// whatever a role that existed still differs in afterwards.
///
/// A best-effort restore (`failures`) records any other statement the server
/// refuses and goes on with the next; a connection that is gone still ends
/// it.
pub async fn apply(
    client: &Client,
    payload: &PgPlanPayload,
    dest: &DestinationRoles,
    plan: RolePlan,
    failures: Option<&rb_core::best_effort::Failures>,
) -> Result<Vec<Kept>> {
    let RolePlan {
        steps,
        kept: planned,
        ..
    } = plan;
    fn push(kept: &mut Vec<Kept>, entry: Kept) {
        if !kept.iter().any(|k| k.field == entry.field) {
            tracing::warn!(deviation = %entry.message, "role left as the destination has it");
            kept.push(entry);
        }
    }
    let mut kept: Vec<Kept> = Vec::new();
    for entry in planned {
        push(&mut kept, entry);
    }
    for step in steps {
        let Err(error) = client.batch_execute(&step.sql).await else {
            continue;
        };
        match step.keeps {
            Some(mut entry) => {
                // A connection that is gone is not a refusal: the restore
                // cannot go on without it.
                if error.is_closed() || error.as_db_error().is_none() {
                    return Err(BackupError::phase_src(
                        Phase::Apply,
                        format!("apply DDL: {}", step.sql),
                        error,
                    ));
                }
                entry.message = format!(
                    "{}the server refused `{}`: {}",
                    entry.message,
                    step.sql.trim_end_matches(';'),
                    crate::connect::describe_pg_error(&error)
                );
                push(&mut kept, entry);
            }
            None if step.sql.starts_with("CREATE ROLE ")
                && error.code() == Some(&tokio_postgres::error::SqlState::DUPLICATE_OBJECT) =>
            {
                // Created by someone else since the roles were read: the
                // read-back compares it like any other.
                tracing::warn!(sql = %step.sql, "role appeared on the destination while restoring");
            }
            None if failures.is_some() && error.as_db_error().is_some() && !error.is_closed() => {
                if let Some(failures) = failures {
                    failures.record(
                        format!("apply DDL: {}", step.sql),
                        crate::connect::describe_pg_error(&error),
                    );
                }
            }
            None => {
                return Err(BackupError::phase_src(
                    Phase::Apply,
                    format!("apply DDL: {}", step.sql),
                    error,
                ))
            }
        }
    }
    if !dest.existing.is_empty() {
        let after = probe(client, payload, dest.major, Phase::Apply).await?;
        for entry in residual(payload, dest, &after) {
            push(&mut kept, entry);
        }
    }
    Ok(kept)
}

/// What a role that existed before the restore still differs in from the
/// source once every change ran: a change the server accepted without
/// effect (a `REVOKE` of a grant another grantor made) is kept and named,
/// like a refused one.
pub fn residual(
    payload: &PgPlanPayload,
    before: &DestinationRoles,
    after: &DestinationRoles,
) -> Vec<Kept> {
    const WHY: &str = "the destination still has it after the restore's change";
    let mut kept = Vec::new();
    for role in &payload.roles {
        if !before.existing.contains_key(&role.name) {
            continue;
        }
        let Some(have) = after.existing.get(&role.name) else {
            continue;
        };
        for attribute in Attribute::ALL {
            if attribute.differs(role, &have.role) {
                kept.push(Kept::new(
                    KeptField::Attribute {
                        role: role.name.clone(),
                        attribute,
                    },
                    format!(
                        "role {} keeps {} (source: {})",
                        quote_ident(&role.name),
                        attribute.describe(&have.role),
                        attribute.describe(role)
                    ),
                    WHY,
                ));
            }
        }
        if have.role.config != role.config {
            kept.push(Kept::new(
                KeptField::Settings {
                    role: role.name.clone(),
                },
                format!(
                    "role {} keeps its own settings ({}) (source: {})",
                    quote_ident(&role.name),
                    setting_names(&have.role.config),
                    setting_names(&role.config)
                ),
                WHY,
            ));
        }
        if have.role.comment != role.comment {
            kept.push(Kept::new(
                KeptField::Comment {
                    role: role.name.clone(),
                },
                format!("role {} keeps its own comment", quote_ident(&role.name)),
                WHY,
            ));
        }
    }
    let wanted = wanted_memberships(payload, after.major);
    let granted = granted_by_pair(&after.memberships);
    let existed = |name: &str| before.existing.contains_key(name);
    let mut pairs: Vec<(&str, &str)> = wanted.keys().copied().collect();
    pairs.extend(granted.keys().map(|(r, m)| (r.as_str(), m.as_str())));
    pairs.sort_unstable();
    pairs.dedup();
    for (role, member) in pairs {
        if !(existed(role) && existed(member)) {
            continue;
        }
        let have: Vec<&PgMembership> = granted
            .get(&(role.to_string(), member.to_string()))
            .map(|rows| rows.iter().map(|row| &row.membership).collect())
            .unwrap_or_default();
        let want = wanted
            .get(&(role, member))
            .map(Vec::as_slice)
            .unwrap_or_default();
        if !same_grants(&have, want) {
            kept.push(Kept::new(
                KeptField::Membership {
                    role: role.to_string(),
                    member: member.to_string(),
                },
                format!(
                    "role {} keeps its membership in {} as {} (source: {})",
                    quote_ident(member),
                    quote_ident(role),
                    describe_grant(have.first().copied()),
                    describe_grant(want.first())
                ),
                WHY,
            ));
        }
    }
    kept
}

/// Order the cluster-wide lists the same way on both sides of a comparison:
/// the catalog sorts names by the collation of the database it is read in,
/// which need not be the same on the two clusters.
pub fn sort_cluster_lists(payload: &mut PgPlanPayload) {
    payload.roles.sort_by(|a, b| a.name.cmp(&b.name));
    payload.memberships.sort_by(|a, b| {
        (
            &a.role,
            &a.member,
            a.admin_option,
            a.inherit_option,
            a.set_option,
        )
            .cmp(&(
                &b.role,
                &b.member,
                b.admin_option,
                b.inherit_option,
                b.set_option,
            ))
    });
}

/// Accept, in the catalog read-back, exactly the fields the restore left as
/// the destination has them: each is copied from the expectation into the
/// observation — so the comparison that follows still checks everything else
/// — and named once as a deviation. A field that reads back as the source has
/// it after all is not a deviation.
pub fn accept_kept(
    expected: &PgPlanPayload,
    actual: &mut PgPlanPayload,
    kept: &[Kept],
) -> Vec<String> {
    let mut deviations = Vec::new();
    for entry in kept {
        let differed = match &entry.field {
            KeptField::Attribute { role, attribute } => {
                patch_role(expected, actual, role, |want, have| {
                    let differs = attribute.differs(want, have);
                    attribute.copy(want, have);
                    differs
                })
            }
            KeptField::Settings { role } => patch_role(expected, actual, role, |want, have| {
                let differs = want.config != have.config;
                have.config = want.config.clone();
                differs
            }),
            KeptField::Comment { role } => patch_role(expected, actual, role, |want, have| {
                let differs = want.comment != have.comment;
                have.comment = want.comment.clone();
                differs
            }),
            KeptField::Membership { role, member } => {
                let pair = |m: &PgMembership| &m.role == role && &m.member == member;
                let want: Vec<PgMembership> = expected
                    .memberships
                    .iter()
                    .filter(|m| pair(m))
                    .cloned()
                    .collect();
                let have: Vec<&PgMembership> =
                    actual.memberships.iter().filter(|m| pair(m)).collect();
                let differs = !same_grants(&have, &want);
                actual.memberships.retain(|m| !pair(m));
                actual.memberships.extend(want);
                differs
            }
        };
        if differed {
            deviations.push(entry.message.clone());
        }
    }
    sort_cluster_lists(actual);
    deviations
}

fn patch_role(
    expected: &PgPlanPayload,
    actual: &mut PgPlanPayload,
    name: &str,
    patch: impl FnOnce(&PgRole, &mut PgRole) -> bool,
) -> bool {
    let Some(want) = expected.roles.iter().find(|role| role.name == name) else {
        return false;
    };
    let Some(have) = actual.roles.iter_mut().find(|role| role.name == name) else {
        return false;
    };
    patch(want, have)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The source's `odoo`, made by `createuser -s odoo`: a superuser without
    /// `REPLICATION` or `BYPASSRLS`.
    fn source_odoo() -> PgRole {
        PgRole {
            name: "odoo".into(),
            superuser: true,
            createdb: true,
            createrole: true,
            inherit: true,
            login: true,
            replication: false,
            bypassrls: false,
            connlimit: -1,
            ..Default::default()
        }
    }

    /// The `odoo` that `docker run -e POSTGRES_USER=odoo postgres` makes: the
    /// bootstrap superuser, every attribute set.
    fn container_odoo() -> ExistingRole {
        ExistingRole {
            role: PgRole {
                replication: true,
                bypassrls: true,
                ..source_odoo()
            },
            bootstrap: true,
        }
    }

    fn payload(roles: Vec<PgRole>, memberships: Vec<PgMembership>) -> PgPlanPayload {
        PgPlanPayload {
            server_major: 13,
            roles,
            memberships,
            ..Default::default()
        }
    }

    fn destination(
        current: &str,
        superuser: bool,
        existing: Vec<ExistingRole>,
    ) -> DestinationRoles {
        DestinationRoles {
            current_user: current.into(),
            current_is_super: superuser,
            grantor: if superuser {
                "postgres".into()
            } else {
                current.into()
            },
            major: 13,
            existing: existing
                .into_iter()
                .map(|role| (role.role.name.clone(), role))
                .collect(),
            memberships: Vec::new(),
        }
    }

    fn sql(plan: &RolePlan) -> Vec<&str> {
        plan.steps.iter().map(|step| step.sql.as_str()).collect()
    }

    fn member(role: &str, member: &str, admin: bool) -> PgMembership {
        PgMembership {
            role: role.into(),
            member: member.into(),
            admin_option: admin,
            inherit_option: None,
            set_option: None,
        }
    }

    #[test]
    fn a_fresh_cluster_gets_exactly_the_cluster_ddl() {
        let payload = crate::model::test_fixture();
        let plan = reconcile(&payload, &destination("postgres", true, vec![])).expect("plan");
        let ddl =
            crate::ddl::build_cluster_ddl(&payload, 16, crate::ExtensionVersionPolicy::Source)
                .expect("ddl");
        assert_eq!(
            sql(&plan),
            ddl.roles.iter().map(String::as_str).collect::<Vec<_>>()
        );
        assert!(plan.steps.iter().all(|step| step.keeps.is_none()));
        assert!(plan.kept.is_empty() && plan.changes.is_empty());
        assert_eq!(plan.created, payload.roles.len());
    }

    /// The case that failed a production restore after 40 minutes: the
    /// container's `odoo` is the bootstrap superuser and the restoring account.
    #[test]
    fn the_container_bootstrap_role_takes_the_source_attributes() {
        let payload = payload(vec![source_odoo()], vec![]);
        let dest = destination("odoo", true, vec![container_odoo()]);
        let plan = reconcile(&payload, &dest).expect("plan");
        assert_eq!(
            sql(&plan),
            vec![
                "ALTER ROLE \"odoo\" WITH NOREPLICATION;",
                "ALTER ROLE \"odoo\" WITH NOBYPASSRLS;",
            ]
        );
        assert!(plan.kept.is_empty(), "{:?}", plan.kept);
        assert_eq!(plan.created, 0);
        assert_eq!(
            plan.changes.get("odoo").expect("changes"),
            &vec!["NOREPLICATION".to_string(), "NOBYPASSRLS".to_string()]
        );
    }

    #[test]
    fn the_bootstrap_superuser_and_the_restoring_account_keep_what_keeps_the_cluster_usable() {
        let target = PgRole {
            superuser: false,
            login: false,
            valid_until: Some("2020-01-01 00:00:00+00".into()),
            connlimit: 3,
            createdb: false,
            ..source_odoo()
        };
        for (current, bootstrap, label) in [
            ("odoo", true, "restoring bootstrap"),
            ("admin", true, "bootstrap only"),
            ("odoo", false, "restoring only"),
        ] {
            let existing = ExistingRole {
                bootstrap,
                ..container_odoo()
            };
            let plan = reconcile(
                &payload(vec![target.clone()], vec![]),
                &destination(current, true, vec![existing]),
            )
            .expect("plan");
            let kept: Vec<_> = plan
                .kept
                .iter()
                .map(|k| match &k.field {
                    KeptField::Attribute { attribute, .. } => *attribute,
                    other => panic!("unexpected {other:?}"),
                })
                .collect();
            assert_eq!(
                kept,
                vec![
                    Attribute::Superuser,
                    Attribute::Login,
                    Attribute::ValidUntil
                ],
                "{label}"
            );
            let statements = sql(&plan);
            // A superuser needs neither CREATEDB nor a free connection slot.
            assert!(
                statements.contains(&"ALTER ROLE \"odoo\" WITH NOCREATEDB;"),
                "{label}"
            );
            assert!(
                statements.contains(&"ALTER ROLE \"odoo\" WITH CONNECTION LIMIT 3;"),
                "{label}"
            );
            assert!(
                statements.iter().all(|s| !s.contains("NOSUPERUSER")
                    && !s.contains("NOLOGIN")
                    && !s.contains("VALID UNTIL")),
                "{label}: {statements:?}"
            );
            let message = &plan.kept[0].message;
            assert!(
                message.starts_with("role \"odoo\" keeps SUPERUSER (source: NOSUPERUSER): it is "),
                "{message}"
            );
        }
    }

    #[test]
    fn an_ordinary_existing_role_is_given_everything() {
        let target = PgRole {
            name: "app".into(),
            login: false,
            inherit: false,
            connlimit: 5,
            valid_until: Some("2030-01-01 00:00:00+00".into()),
            ..Default::default()
        };
        let existing = ExistingRole {
            role: PgRole {
                name: "app".into(),
                superuser: true,
                login: true,
                inherit: true,
                connlimit: -1,
                ..Default::default()
            },
            bootstrap: false,
        };
        let plan = reconcile(
            &payload(vec![target], vec![]),
            &destination("postgres", true, vec![existing]),
        )
        .expect("plan");
        assert!(plan.kept.is_empty());
        assert_eq!(
            sql(&plan),
            vec![
                "ALTER ROLE \"app\" WITH NOSUPERUSER;",
                "ALTER ROLE \"app\" WITH NOINHERIT;",
                "ALTER ROLE \"app\" WITH NOLOGIN;",
                "ALTER ROLE \"app\" WITH CONNECTION LIMIT 5;",
                "ALTER ROLE \"app\" WITH VALID UNTIL '2030-01-01 00:00:00+00';",
            ]
        );
        assert!(plan.steps.iter().all(|step| step.keeps.is_some()));
    }

    #[test]
    fn a_restoring_account_without_superuser_keeps_what_the_restore_relies_on() {
        let restorer = ExistingRole {
            role: PgRole {
                name: "restorer".into(),
                createdb: true,
                createrole: true,
                inherit: true,
                login: true,
                bypassrls: true,
                connlimit: -1,
                ..Default::default()
            },
            bootstrap: false,
        };
        let target = PgRole {
            name: "restorer".into(),
            login: true,
            connlimit: 2,
            replication: true,
            ..Default::default()
        };
        let plan = reconcile(
            &payload(vec![target], vec![]),
            &destination("restorer", false, vec![restorer]),
        )
        .expect("plan");
        let kept: Vec<_> = plan
            .kept
            .iter()
            .filter_map(|k| match &k.field {
                KeptField::Attribute { attribute, .. } => Some(*attribute),
                _ => None,
            })
            .collect();
        assert_eq!(
            kept,
            vec![
                Attribute::Createdb,
                Attribute::Createrole,
                Attribute::Inherit,
                Attribute::Bypassrls,
                Attribute::ConnectionLimit,
            ]
        );
        // What takes nothing away is still given.
        assert_eq!(
            sql(&plan),
            vec!["ALTER ROLE \"restorer\" WITH REPLICATION;"]
        );
    }

    #[test]
    fn an_expiry_the_source_drops_is_cleared_and_infinity_is_no_expiry() {
        let existing = ExistingRole {
            role: PgRole {
                valid_until: Some("2020-01-01 00:00:00+00".into()),
                ..source_odoo()
            },
            bootstrap: true,
        };
        let plan = reconcile(
            &payload(vec![source_odoo()], vec![]),
            &destination("odoo", true, vec![existing]),
        )
        .expect("plan");
        assert_eq!(
            sql(&plan),
            vec!["ALTER ROLE \"odoo\" WITH VALID UNTIL 'infinity';"]
        );
        let cleared = PgRole {
            valid_until: Some("infinity".into()),
            ..source_odoo()
        };
        assert!(!Attribute::ValidUntil.differs(&cleared, &source_odoo()));
    }

    #[test]
    fn settings_and_comment_of_an_existing_role_become_the_source_ones() {
        let target = PgRole {
            config: vec!["search_path=app, public".into()],
            comment: None,
            ..source_odoo()
        };
        let existing = ExistingRole {
            role: PgRole {
                config: vec!["statement_timeout=5s".into(), "search_path=other".into()],
                comment: Some("container admin".into()),
                ..source_odoo()
            },
            bootstrap: true,
        };
        let plan = reconcile(
            &payload(vec![target], vec![]),
            &destination("odoo", true, vec![existing]),
        )
        .expect("plan");
        assert_eq!(
            sql(&plan),
            vec![
                "ALTER ROLE \"odoo\" RESET ALL;",
                "ALTER ROLE \"odoo\" SET search_path TO app, public;",
                "COMMENT ON ROLE \"odoo\" IS NULL;",
            ]
        );
        let settings = plan.steps[0].keeps.as_ref().expect("kept on refusal");
        // Names only: a setting's value may be anything its owner typed.
        assert!(
            settings
                .message
                .contains("(statement_timeout, search_path)"),
            "{}",
            settings.message
        );
        assert!(!settings.message.contains("5s"), "{}", settings.message);
    }

    #[test]
    fn memberships_among_existing_roles_follow_the_source() {
        let roles = vec![
            PgRole {
                name: "readers".into(),
                inherit: true,
                connlimit: -1,
                ..Default::default()
            },
            PgRole {
                name: "app".into(),
                inherit: true,
                login: true,
                connlimit: -1,
                ..Default::default()
            },
            PgRole {
                name: "writers".into(),
                inherit: true,
                connlimit: -1,
                ..Default::default()
            },
        ];
        let existing = roles
            .iter()
            .map(|role| ExistingRole {
                role: role.clone(),
                bootstrap: false,
            })
            .collect();
        let mut dest = destination("postgres", true, existing);
        dest.memberships = vec![
            GrantedMembership {
                membership: member("readers", "app", true),
                grantor: None,
            },
            GrantedMembership {
                membership: member("writers", "app", false),
                grantor: None,
            },
        ];
        let payload = payload(
            roles,
            vec![
                member("readers", "app", false),
                member("writers", "readers", false),
            ],
        );
        let plan = reconcile(&payload, &dest).expect("plan");
        assert_eq!(
            sql(&plan),
            vec![
                "REVOKE \"writers\" FROM \"app\";",
                "REVOKE ADMIN OPTION FOR \"readers\" FROM \"app\";",
                "GRANT \"writers\" TO \"readers\";",
            ]
        );
        assert!(plan.steps.iter().all(|step| step.keeps.is_some()));
    }

    #[test]
    fn from_16_a_grant_is_updated_in_place_and_other_grantors_rows_go() {
        let roles = vec![
            PgRole {
                name: "readers".into(),
                inherit: true,
                connlimit: -1,
                ..Default::default()
            },
            PgRole {
                name: "app".into(),
                inherit: true,
                login: true,
                connlimit: -1,
                ..Default::default()
            },
        ];
        let existing = roles
            .iter()
            .map(|role| ExistingRole {
                role: role.clone(),
                bootstrap: false,
            })
            .collect();
        let mut dest = destination("postgres", true, existing);
        dest.major = 16;
        let granted = |admin: bool, inherit: bool, grantor: &str| GrantedMembership {
            membership: PgMembership {
                inherit_option: Some(inherit),
                set_option: Some(true),
                ..member("readers", "app", admin)
            },
            grantor: Some(grantor.into()),
        };
        let mut source = payload(roles.clone(), vec![member("readers", "app", false)]);
        source.server_major = 15;

        // A pre-16 source's grant inherits: the restore's own grant takes
        // that, and loses the ADMIN OPTION, in place — `REVOKE ADMIN OPTION`
        // would refuse when the grantor is the member itself.
        dest.memberships = vec![granted(true, false, "postgres")];
        let plan = reconcile(&source, &dest).expect("plan");
        assert_eq!(
            sql(&plan),
            vec!["GRANT \"readers\" TO \"app\" WITH ADMIN FALSE, INHERIT TRUE, SET TRUE;"]
        );

        // Another grantor's differing row goes; the restore grants its own.
        dest.memberships = vec![granted(false, false, "boss")];
        let plan = reconcile(&source, &dest).expect("plan");
        assert_eq!(
            sql(&plan),
            vec![
                "REVOKE \"readers\" FROM \"app\" GRANTED BY \"boss\";",
                "GRANT \"readers\" TO \"app\" WITH ADMIN FALSE, INHERIT TRUE, SET TRUE;",
            ]
        );

        // One row already as the source has it: only the others go.
        dest.memberships = vec![
            granted(false, true, "boss"),
            granted(true, true, "postgres"),
        ];
        let plan = reconcile(&source, &dest).expect("plan");
        assert_eq!(
            sql(&plan),
            vec!["REVOKE \"readers\" FROM \"app\" GRANTED BY \"postgres\";"]
        );

        // A membership the source does not have goes, grantor by grantor.
        dest.memberships = vec![granted(false, true, "boss")];
        let plan = reconcile(&self::payload(roles, vec![]), &dest).expect("plan");
        assert_eq!(
            sql(&plan),
            vec!["REVOKE \"readers\" FROM \"app\" GRANTED BY \"boss\";"]
        );
    }

    #[test]
    fn a_restoring_account_without_superuser_keeps_its_memberships() {
        let roles = vec![
            PgRole {
                name: "owner".into(),
                connlimit: -1,
                ..Default::default()
            },
            PgRole {
                name: "restorer".into(),
                login: true,
                createdb: true,
                createrole: true,
                connlimit: -1,
                ..Default::default()
            },
        ];
        let existing = roles
            .iter()
            .map(|role| ExistingRole {
                role: role.clone(),
                bootstrap: false,
            })
            .collect();
        let mut dest = destination("restorer", false, existing);
        dest.memberships = vec![GrantedMembership {
            membership: member("owner", "restorer", true),
            grantor: None,
        }];
        let plan = reconcile(&payload(roles, vec![]), &dest).expect("plan");
        assert!(plan.steps.is_empty(), "{:?}", sql(&plan));
        assert!(matches!(
            &plan.kept[..],
            [Kept { field: KeptField::Membership { role, member }, .. }]
                if role == "owner" && member == "restorer"
        ));
    }

    #[test]
    fn what_still_differs_after_the_changes_is_kept_only_for_roles_that_existed() {
        let created = PgRole {
            name: "new".into(),
            connlimit: -1,
            ..Default::default()
        };
        let payload = payload(vec![source_odoo(), created.clone()], vec![]);
        let before = destination("odoo", true, vec![container_odoo()]);
        let mut after = before.clone();
        after.existing.insert(
            "new".into(),
            ExistingRole {
                role: PgRole {
                    login: true,
                    ..created
                },
                bootstrap: false,
            },
        );
        let kept = residual(&payload, &before, &after);
        let fields: Vec<_> = kept.iter().map(|k| k.field.clone()).collect();
        assert_eq!(
            fields,
            vec![
                KeptField::Attribute {
                    role: "odoo".into(),
                    attribute: Attribute::Replication
                },
                KeptField::Attribute {
                    role: "odoo".into(),
                    attribute: Attribute::Bypassrls
                },
            ]
        );
    }

    #[test]
    fn the_read_back_accepts_exactly_the_kept_fields() {
        let expected = payload(
            vec![PgRole {
                superuser: false,
                ..source_odoo()
            }],
            vec![],
        );
        let mut actual = payload(
            vec![PgRole {
                superuser: true,
                replication: true,
                ..source_odoo()
            }],
            vec![member("x", "odoo", false)],
        );
        let kept = vec![
            Kept::new(
                KeptField::Attribute {
                    role: "odoo".into(),
                    attribute: Attribute::Superuser,
                },
                "role \"odoo\" keeps SUPERUSER (source: NOSUPERUSER)".into(),
                "it is the account running the restore",
            ),
            Kept::new(
                KeptField::Membership {
                    role: "x".into(),
                    member: "odoo".into(),
                },
                "membership".into(),
                "why",
            ),
            // Kept, but reads back as the source has it: no deviation.
            Kept::new(
                KeptField::Comment {
                    role: "odoo".into(),
                },
                "comment".into(),
                "why",
            ),
        ];
        let deviations = accept_kept(&expected, &mut actual, &kept);
        assert_eq!(
            deviations,
            vec![
                "role \"odoo\" keeps SUPERUSER (source: NOSUPERUSER): it is the account running \
                 the restore"
                    .to_string(),
                "membership: why".to_string(),
            ]
        );
        // REPLICATION was not kept: it still fails the comparison.
        assert_ne!(actual, expected);
        actual.roles[0].replication = false;
        assert_eq!(actual, expected);
    }

    #[test]
    fn cluster_lists_compare_independently_of_collation_order() {
        let mut a = payload(
            vec![
                PgRole {
                    name: "b".into(),
                    ..Default::default()
                },
                PgRole {
                    name: "A".into(),
                    ..Default::default()
                },
            ],
            vec![member("b", "A", false), member("A", "b", false)],
        );
        let mut b = a.clone();
        b.roles.reverse();
        b.memberships.reverse();
        sort_cluster_lists(&mut a);
        sort_cluster_lists(&mut b);
        assert_eq!(a, b);
    }
}
