//! What a start of the database does about its role's password. Row: "On every start the server's role holds the deployment's current
//! credential: a primary start resets it before serving, a replica serves only the role its primary replicated, and a promoted replica
//! resets it before it serves as primary." (`P.secrets.a-postgres-role-password-is-the-served-value-on-every-start`, Beyond repo.)
//!
//! The kinds of start ([`StartKind`]): a cold start of a primary (a boot, a restart, a fork-branch or restore on a cloned volume: the data
//! directory may carry any role hash) runs `post_start`, whose FIRST statement is `ALTER ROLE postgres WITH PASSWORD <served verifier>`; a replica
//! is a read-only standby that serves the role its primary replicated (the primary reset it) and runs nothing; a successor takes over a running
//! postgres (the same process, so the role is whatever this instance last set); a promotion (`pg_ctl promote`, the `promote` RPC) makes a replica
//! a primary, and the RPC answers ok only after the reset (`ALTER ROLE` alone: the rest of `post_start` was replicated).
//! `plan` is called by `supervisor::run` (cold start and replica: whether post_start runs, whether it opens with the reset), by
//! `supervisor::build_post_start_script`, and by `rpc::dispatch` for `promote`. The served verifier is the one the driver hands the guest
//! over the env relay, read from MMDS at the start (at promotion: at the promotion).
//!
//! Liveness partner: `plan`'s ensures is an iff, so a primary cold start and a promotion are always planned the reset (completeness), and the
//! reset is idempotent (`role_after` of `served` is `served`), so a retry after a failed post_start or a failed reset converges.

use vstd::prelude::*;

verus! {

/// The kinds of start.
#[derive(Clone, Copy)]
pub enum StartKind {
    /// A cold start of a primary: a boot, a restart, a fork-branch or a restore.
    Cold,
    /// A cold start of a hot standby.
    Replica,
    /// A successor taking over a running postgres.
    Successor,
    /// A replica promoted to primary.
    Promotion,
}

/// What a start does.
#[derive(Clone, Copy)]
pub struct Plan {
    /// `post_start` runs.
    pub post_start: bool,
    /// The role's password is set to the served value, before the server serves as a primary.
    pub reset_role: bool,
}

/// The role's password hash after a start that planned `p`, given the one the data directory held and the served one.
pub open spec fn role_after(stored: Option<Seq<u8>>, served: Seq<u8>, p: Plan) -> Option<Seq<u8>> {
    if p.reset_role { Some(served) } else { stored }
}

/// The plan for a start.
pub fn plan(kind: StartKind) -> (p: Plan)
    ensures
        p == plan_spec(kind),
        // A cold primary start runs post_start, which resets the role first.
        kind is Cold ==> p.post_start && p.reset_role,
        // A promoted replica resets the role before it serves as primary (and runs no post_start: its setup was replicated).
        kind is Promotion ==> p.reset_role && !p.post_start,
        // A replica serves only the role its primary replicated; a successor is the same process.
        (kind is Replica || kind is Successor) ==> !p.reset_role && !p.post_start,
        // Every start that serves as a primary with a role of unknown origin resets it, and no other does.
        p.reset_role <==> (kind is Cold || kind is Promotion),
{
    let reset = match kind {
        StartKind::Cold => !cfg!(feature = "mut_start_keeps_stored_role"),
        StartKind::Promotion => !cfg!(feature = "mut_promotion_skips_reset"),
        StartKind::Replica | StartKind::Successor => false,
    };
    Plan { post_start: matches!(kind, StartKind::Cold), reset_role: reset }
}

/// A primary's cold start, whatever the data directory carried (a fork's or restore's source hash among it), leaves the role with exactly the served
/// value: the source's hash, when it differs, is gone. The same holds at a promotion, whatever the replicated hash was.
pub proof fn a_start_holds_the_served_value(stored: Option<Seq<u8>>, served: Seq<u8>, kind: StartKind)
    requires
        kind is Cold || kind is Promotion,
    ensures
        ({
            let p = plan_spec(kind);
            role_after(stored, served, p) == Some(served)
                && (stored is Some && stored->Some_0 != served ==> role_after(stored, served, p) != stored)
        }),
{
}

/// A replica serves exactly the role it was given: the primary's, which the primary's own reset set.
pub proof fn a_replica_serves_the_replicated_role(stored: Option<Seq<u8>>, served: Seq<u8>)
    ensures
        role_after(stored, served, plan_spec(StartKind::Replica)) == stored,
{
}

/// Retrying after a failed start or promotion converges: the reset applied twice is the reset applied once.
pub proof fn the_reset_is_idempotent(stored: Option<Seq<u8>>, served: Seq<u8>, kind: StartKind)
    ensures
        role_after(role_after(stored, served, plan_spec(kind)), served, plan_spec(kind)) == role_after(stored, served, plan_spec(kind)),
{
}

/// The spec of `plan`'s answer.
pub open spec fn plan_spec(kind: StartKind) -> Plan {
    Plan { post_start: kind is Cold, reset_role: kind is Cold || kind is Promotion }
}

} // verus!
