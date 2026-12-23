//! The commands that talk to an agent, each with its flags
//! (`docs/protocol/cli.md`; flag names from the public command docs).
//!
//! C1 builds the lists: `status` and `job status` without an ID, `eval
//! list` and `node status` without an ID. C2 builds the job reads, C3 the
//! job writes, C4 the node commands. What later milestones build answers [`ERR_NOT_BUILT`] until
//! then.

mod alloc_status;
mod eval_list;
pub(crate) mod eval_status;
mod job_allocs;
pub(crate) mod job_deployments;
mod job_dispatch;
mod job_eval;
mod job_history;
mod job_inspect;
mod job_periodic;
mod job_plan;
mod job_revert;
mod job_run;
mod job_scale;
mod job_status;
mod job_stop;
mod job_validate;
mod jobspec;
mod node_drain;
mod node_eligibility;
mod node_status;
mod operator_raft;
mod server;
pub(crate) mod status;

use std::io::Write;

use ronin_api::{ApiError, Client, Response};
use ronin_structs::duration::parse_go_signed;
use serde_json::Value;
use tokio::runtime::Runtime;

use crate::flags::go_bool;
use crate::global::Global;
use crate::lookup::{self, CliError};
use crate::monitor::monitor;
use crate::output::{self, Format};
use crate::report;

pub use alloc_status::{HINT_ALLOC, alloc_status};
pub(crate) use eval_list::eval_table;
pub use eval_list::{ERR_QUERYING_EVALS, HINT_EVALS, NO_EVALS, PAGINATED, eval_list};
pub use eval_status::{HINT_EVAL, eval_status};
pub use job_allocs::job_allocs;
pub use job_deployments::job_deployments;
pub use job_dispatch::{
    DISPATCH_FILTER, DISPATCHED, ERR_DISPATCH_ARGS, ERR_DISPATCHING, ERR_PAYLOAD, job_dispatch,
};
pub use job_eval::{CREATED_EVAL, ERR_EVALUATING, job_eval};
pub use job_history::{ERR_DIFF_WITHOUT_P, job_history};
pub use job_inspect::job_inspect;
pub use job_periodic::{ERR_FORCING, FORCED, PERIODIC_FILTER, job_periodic_force};
pub use job_plan::{
    ALL_PLACED, CHECK_INDEX_ADVICE, DRY_RUN, ERR_PLANNING, EXIT_PLAN_ERROR, FAILED_PLACEMENTS,
    job_plan,
};
pub use job_revert::{ERR_REVERT_ARGS, ERR_REVERTING, job_revert};
pub use job_run::{ERR_REGISTERING, EVAL_ID, HINT_RUN, JOB_NOT_UPDATED, REGISTERED, job_run};
pub use job_scale::{
    ERR_SCALE_ARGS, ERR_SCALE_GROUP, ERR_SCALING, SCALE_MESSAGE, SCALED, job_scale,
};
pub use job_status::{ERR_QUERYING_JOB, HINT_JOB, JOB_JSON_TYPE, job_status};
pub use job_stop::{ERR_STOPPING, job_stop};
pub use job_validate::{ERR_VALIDATING, VALIDATION_ERRORS, VALIDATION_OK, job_validate};
pub use jobspec::{ERR_JOB_STRUCT, ERR_PARSE_JSON, UNEXPECTED_EOF};
pub use node_drain::{
    DRAIN_NOT_CONFIRMED, ERR_DRAIN_FLAGS, ERR_DRAINING, ERR_PARSE_ANSWER, HELP_HINT_DRAIN,
    node_drain,
};
pub use node_eligibility::{
    ERR_ELIGIBILITY, ERR_ELIGIBILITY_FLAGS, HELP_HINT_ELIGIBILITY, node_eligibility,
};
pub use node_status::{
    ERR_NO_CLIENT, ERR_NODE_ARGS, ERR_QUERYING_NODES, HINT_NODE, HINT_NODES, NO_ALLOCS, node_status,
};
pub(crate) use node_status::{live, or_none};
pub use operator_raft::{
    BOTH_PEERS, ERR_LEADERSHIP, ERR_LISTING_PEERS, ERR_PEER_REMOVE, ERR_TRANSFER_NO_PEER, FOLLOWER,
    LEADER, LEADERSHIP_TRANSFERRED, MISSING_PEER, PEER_REMOVED, list_peers, remove_peer,
    transfer_leadership,
};
pub use server::{
    ERR_FORCE_LEAVE, ERR_JOINING, ERR_QUERYING_LEADER, ERR_QUERYING_SERVERS, HINT_SERVERS, JOINED,
    server_force_leave, server_join, server_members,
};
pub use status::{ERR_SEARCHING, ERR_UNRESOLVED, MULTIPLE_MATCHES, status};
pub(crate) use status::{date, job_table};

/// What a command that is not built yet answers (exit 1).
///
/// Provisional: it disappears as the CLI core plan's milestones build the
/// commands.
pub const ERR_NOT_BUILT: &str = "Error: this command is not implemented yet";

/// `job allocs`, `job deployments`, `job inspect` and `job history`
/// without exactly one argument.
///
/// Provisional (CLI core plan Q14): unrecorded; it follows
/// [`ERR_JOB_STATUS_ARGS`].
pub const ERR_JOB_ARG: &str = "This command takes one argument: <job>";

/// `alloc status` and `eval status` without exactly one argument: the
/// text after `This command takes one argument: `.
///
/// Provisional (CLI core plan Q12): unrecorded; it follows [`ERR_JOB_ARG`].
pub const ERR_ONE_ARG: &str = "This command takes one argument:";

/// `job scale`'s count or `job revert`'s version is no whole number;
/// followed by the quoted argument.
///
/// Provisional (CLI core plan Q19): unrecorded.
pub const ERR_NUMBER: &str = "Error: not a whole number:";

/// `job status` with more than one argument (`cli-basics/flag-after-positional`).
pub const ERR_JOB_STATUS_ARGS: &str = "This command takes either no arguments or one: <job>";

/// `status` with more than one argument.
///
/// Provisional: only `job status`'s text is recorded
/// ([`ERR_JOB_STATUS_ARGS`]); this follows its form.
pub const ERR_STATUS_ARGS: &str = "This command takes either no arguments or one: <identifier>";

/// The line after an argument-count error of `status` and `job status`,
/// with the recorded words (`cli-basics/flag-after-positional`: `job status`
/// names `nomad status`).
pub const HELP_HINT_STATUS: &str = "For additional help try 'nomad status -help'";

/// Prefix of a failed job list request (`cli-basics/refused-address`),
/// followed by the error.
pub const ERR_QUERYING_JOBS: &str = "Error querying jobs:";

/// What `status` and `job status` print for an empty job list
/// (`cli-basics/hints-off`).
pub const NO_RUNNING_JOBS: &str = "No running jobs";

/// The hint after the job list (`cli-lists/status`, `empty-status`).
pub const HINT_JOBS: &str = "View and manage Nomad jobs in the Web UI";

/// `status [options] [<identifier>]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct StatusArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Print full IDs.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// Accepted and ignored: ronin opens no browser (CLI core plan Q10).
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub ui: Option<bool>,
    /// A job, allocation, evaluation, deployment or node, by ID or prefix.
    #[arg(value_name = "identifier")]
    pub args: Vec<String>,
}

/// `job status [options] [<job>]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct JobStatusArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Print full IDs.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// Print the job as JSON.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub json: Option<bool>,
    /// Print the job through a Go template.
    #[arg(long = "t", value_name = "template")]
    pub template: Option<String>,
    /// Add the job's evaluations to the view.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub evals: Option<bool>,
    /// Include allocations of earlier jobs with the same ID.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub all_allocs: Option<bool>,
    /// Show the job's key block alone.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub short: Option<bool>,
    /// The job, by ID or prefix.
    #[arg(value_name = "job")]
    pub args: Vec<String>,
}

/// `job allocs [options] <job>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct JobAllocsArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Print full IDs and more columns.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// Include allocations of earlier jobs with the same ID.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub all: Option<bool>,
    /// Print the allocations as JSON.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub json: Option<bool>,
    /// Print the allocations through a Go template.
    #[arg(long = "t", value_name = "template")]
    pub template: Option<String>,
    /// The job, by ID or prefix.
    #[arg(value_name = "job")]
    pub args: Vec<String>,
}

/// `job deployments [options] <job>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct JobDeploymentsArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Print full IDs.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// Include deployments of earlier jobs with the same ID.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub all: Option<bool>,
    /// Show the latest deployment only.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub latest: Option<bool>,
    /// Print the deployments as JSON.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub json: Option<bool>,
    /// Print the deployments through a Go template.
    #[arg(long = "t", value_name = "template")]
    pub template: Option<String>,
    /// The job, by ID or prefix.
    #[arg(value_name = "job")]
    pub args: Vec<String>,
}

/// `job inspect [options] <job>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct JobInspectArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Print this version of the job.
    #[arg(long, value_name = "version")]
    pub version: Option<u64>,
    /// Print the job through a Go template.
    #[arg(long = "t", value_name = "template")]
    pub template: Option<String>,
    /// Print the job alone, without the `Job` wrapper.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub json: Option<bool>,
    /// Print the job's HCL source (refused: HCL is not supported yet).
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub hcl: Option<bool>,
    /// Print the job's HCL variables (refused: HCL is not supported yet).
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub with_vars: Option<bool>,
    /// The job, by ID or prefix.
    #[arg(value_name = "job")]
    pub args: Vec<String>,
}

/// `job history [options] <job>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct JobHistoryArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Print each version's job as JSON.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub full: Option<bool>,
    /// Print what changed from one version to the next.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub p: Option<bool>,
    /// Print the versions as JSON.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub json: Option<bool>,
    /// Print the versions through a Go template.
    #[arg(long = "t", value_name = "template")]
    pub template: Option<String>,
    /// Show this version only.
    #[arg(long, value_name = "version")]
    pub version: Option<u64>,
    /// With `-p`, compare every version with this one.
    #[arg(long, value_name = "version")]
    pub diff_version: Option<u64>,
    /// The job, by ID or prefix.
    #[arg(value_name = "job")]
    pub args: Vec<String>,
}

/// `job validate [options] <path>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct JobValidateArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Read the file as a JSON job (required: HCL is not supported yet).
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub json: Option<bool>,
    #[command(flatten)]
    #[allow(missing_docs)]
    pub hcl: HclFlags,
    /// The job file.
    #[arg(value_name = "path")]
    pub args: Vec<String>,
}

/// The HCL-only flags of `job run`, `job plan` and `job validate`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct HclFlags {
    /// An HCL variable (refused: HCL is not supported yet).
    #[arg(long, value_name = "key=value")]
    pub var: Vec<String>,
    /// A file of HCL variables (refused: HCL is not supported yet).
    #[arg(long, value_name = "path")]
    pub var_file: Vec<String>,
    /// Strict HCL2 parsing (refused: HCL is not supported yet).
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub hcl2_strict: Option<bool>,
}

impl HclFlags {
    /// [`ERR_HCL`](crate::ERR_HCL) when any of them is given, with any
    /// value (CLI core plan R2).
    ///
    /// # Errors
    ///
    /// The HCL refusal.
    pub fn refuse(&self) -> Result<(), String> {
        if self.var.is_empty() && self.var_file.is_empty() && self.hcl2_strict.is_none() {
            Ok(())
        } else {
            Err(crate::ERR_HCL.to_owned())
        }
    }
}

/// `job plan [options] <path>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct JobPlanArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Read the file as a JSON job (required: HCL is not supported yet).
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub json: Option<bool>,
    /// Print what would change (default true).
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub diff: Option<bool>,
    /// Print more detail (the same so far).
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// Override soft-mandatory policies.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub policy_override: Option<bool>,
    #[command(flatten)]
    #[allow(missing_docs)]
    pub hcl: HclFlags,
    /// The job file.
    #[arg(value_name = "path")]
    pub args: Vec<String>,
}

/// `job run [options] <path>` and `run`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct JobRunArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Read the file as a JSON job (required: HCL is not supported yet).
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub json: Option<bool>,
    /// Print the evaluation ID and return instead of following it.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub detach: Option<bool>,
    /// Register only if the job's modify index is this one (0: only a new
    /// job).
    #[arg(long, value_name = "index")]
    pub check_index: Option<u64>,
    /// Print full IDs while following the evaluation.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// The priority of the evaluation the registration creates.
    #[arg(long, value_name = "priority")]
    pub eval_priority: Option<i64>,
    /// Keep the running groups' counts.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub preserve_counts: Option<bool>,
    /// Override soft-mandatory policies.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub policy_override: Option<bool>,
    /// Print the job as it would be sent, and send nothing.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub output: Option<bool>,
    /// Use this Consul namespace for the job.
    #[arg(long, value_name = "namespace")]
    pub consul_namespace: Option<String>,
    /// Use this Vault namespace for the job.
    #[arg(long, value_name = "namespace")]
    pub vault_namespace: Option<String>,
    /// Keep the resources of the running allocations.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub preserve_resources: Option<bool>,
    #[command(flatten)]
    #[allow(missing_docs)]
    pub hcl: HclFlags,
    /// The job file.
    #[arg(value_name = "path")]
    pub args: Vec<String>,
}

/// `job stop [options] <job>` and `stop`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct JobStopArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Print the evaluation ID and return instead of following it.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub detach: Option<bool>,
    /// Remove the job from the agent's state after stopping it.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub purge: Option<bool>,
    /// Stop the job in every region of a multiregion job.
    #[arg(long = "global", num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub all_regions: Option<bool>,
    /// Skip the tasks' shutdown delay.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub no_shutdown_delay: Option<bool>,
    /// The priority of the evaluation the stop creates.
    #[arg(long, value_name = "priority")]
    pub eval_priority: Option<i64>,
    /// Accepted; ronin never asks for confirmation (CLI core plan Q19).
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub yes: Option<bool>,
    /// Print full IDs while following the evaluation.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// The job, by ID or prefix.
    #[arg(value_name = "job")]
    pub args: Vec<String>,
}

/// `job eval [options] <job>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct JobEvalArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Print the evaluation ID and return instead of following it.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub detach: Option<bool>,
    /// Reschedule failed allocations even when their policy would not.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub force_reschedule: Option<bool>,
    /// Print full IDs.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// The job, by ID or prefix.
    #[arg(value_name = "job")]
    pub args: Vec<String>,
}

/// `job scale`, `job revert`, `job dispatch` and `job periodic force`:
/// `[options] <job> [args]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct JobFollowArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Print full IDs while following the evaluation.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// Print the evaluation ID and return instead of following it.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub detach: Option<bool>,
    /// The job, by ID or prefix, and the command's arguments.
    #[arg(value_name = "args")]
    pub args: Vec<String>,
}

/// `job scale [options] <job> [<group>] <count>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct JobScaleArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub follow: JobFollowArgs,
    /// Scale only if the job's modify index is this one.
    #[arg(long, value_name = "index")]
    pub check_index: Option<u64>,
}

/// `job dispatch [options] <job> [<payload file>]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct JobDispatchArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub follow: JobFollowArgs,
    /// Metadata for the dispatched job, `key=value`; repeatable.
    #[arg(long, value_name = "key=value")]
    pub meta: Vec<String>,
}

/// `alloc status [options] <alloc>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct AllocStatusArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Print the short form: no resources, events or metrics.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub short: Option<bool>,
    /// Print full IDs, absolute times and the placement metrics.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// Print the allocation as JSON.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub json: Option<bool>,
    /// Print the allocation through a Go template.
    #[arg(long = "t", value_name = "template")]
    pub template: Option<String>,
    /// The allocation, by ID or prefix.
    #[arg(value_name = "alloc")]
    pub args: Vec<String>,
}

/// `eval status [options] <eval>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct EvalStatusArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Print full IDs, absolute times and every plan column.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// Print the evaluation as JSON.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub json: Option<bool>,
    /// Print the evaluation through a Go template.
    #[arg(long = "t", value_name = "template")]
    pub template: Option<String>,
    /// Follow the evaluation like `job run` does.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub monitor: Option<bool>,
    /// The evaluation, by ID or prefix.
    #[arg(value_name = "eval")]
    pub args: Vec<String>,
}

/// `eval list [options]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct EvalListArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Print full IDs.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// Print the evaluations as JSON.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub json: Option<bool>,
    /// Print the evaluations through a Go template.
    #[arg(long = "t", value_name = "template")]
    pub template: Option<String>,
    /// How many evaluations to list per page.
    #[arg(long, value_name = "n")]
    pub per_page: Option<i32>,
    /// Where the page starts.
    #[arg(long, value_name = "token")]
    pub page_token: Option<String>,
    /// A filter expression on the evaluations.
    #[arg(long, value_name = "expression")]
    pub filter: Option<String>,
    /// Only evaluations of this job.
    #[arg(long, value_name = "job")]
    pub job: Option<String>,
    /// Only evaluations with this status.
    #[arg(long, value_name = "status")]
    pub status: Option<String>,
    /// No arguments are taken.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

/// `node status [options] [<node>]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct NodeStatusArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Print full IDs and more columns.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// Print the nodes as JSON.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub json: Option<bool>,
    /// Print the nodes through a Go template.
    #[arg(long = "t", value_name = "template")]
    pub template: Option<String>,
    /// Show one node without its resources and events.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub short: Option<bool>,
    /// Show the node of the agent asked.
    #[arg(long = "self", num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub this: Option<bool>,
    /// Show one node's CPU, memory and disk statistics.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub stats: Option<bool>,
    /// Add each node's running allocation count to the list.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub allocs: Option<bool>,
    /// Add each node's operating system to the list.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub os: Option<bool>,
    /// List the node IDs alone.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub quiet: Option<bool>,
    /// A filter expression on the nodes.
    #[arg(long, value_name = "expression")]
    pub filter: Option<String>,
    /// How many nodes to list per page.
    #[arg(long, value_name = "n")]
    pub per_page: Option<i32>,
    /// Where the page starts.
    #[arg(long, value_name = "token")]
    pub page_token: Option<String>,
    /// The node, by ID or prefix.
    #[arg(value_name = "node")]
    pub args: Vec<String>,
}

/// `node eligibility [options] <node>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct NodeEligibilityArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Let the scheduler place allocations on the node.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub enable: Option<bool>,
    /// Keep the scheduler from placing new allocations on the node.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub disable: Option<bool>,
    /// Change the node of the agent asked.
    #[arg(long = "self", num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub this: Option<bool>,
    /// The node, by ID or prefix.
    #[arg(value_name = "node")]
    pub args: Vec<String>,
}

/// `operator raft list-peers [options]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct ListPeersArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Let any server answer, not only the leader.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub stale: Option<bool>,
}

/// `operator raft remove-peer`: no `-peer-address`
/// (`cli-cluster/remove-peer-address`).
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct RemovePeerArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// The server's ID.
    #[arg(long, value_name = "id")]
    pub peer_id: Option<String>,
}

/// `operator raft transfer-leadership`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct PeerArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// The server's ID.
    #[arg(long, value_name = "id")]
    pub peer_id: Option<String>,
    /// The server's address, `IP:port`.
    #[arg(long, value_name = "address")]
    pub peer_address: Option<String>,
}

/// `server members [options]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct ServerMembersArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Add the protocol and every tag (an older name of -verbose).
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub detailed: Option<bool>,
    /// Add the protocol and every tag.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// Print the members as JSON.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub json: Option<bool>,
    /// Print the members through a Go template.
    #[arg(long = "t", value_name = "template")]
    pub template: Option<String>,
    /// No arguments are taken.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

/// `server join [options] <addr> [<addr>...]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct ServerJoinArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// The servers' gossip addresses, `host[:port]`.
    #[arg(value_name = "addr")]
    pub args: Vec<String>,
}

/// `server force-leave [options] <node>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct ServerForceLeaveArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Remove the member from the member list at once.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub prune: Option<bool>,
    /// The member's name.
    #[arg(value_name = "node")]
    pub args: Vec<String>,
}

/// `node drain [options] <node>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct NodeDrainArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Start draining the node.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub enable: Option<bool>,
    /// Stop draining the node.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub disable: Option<bool>,
    /// Do not ask for confirmation.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub yes: Option<bool>,
    /// Return once the drain is set instead of following it.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub detach: Option<bool>,
    /// How long the allocations may take to move before they are stopped
    /// (a Go duration; one hour when not given).
    #[arg(long, value_name = "duration", value_parser = parse_go_signed)]
    pub deadline: Option<i64>,
    /// Stop the allocations at once, without a deadline to move.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub force: Option<bool>,
    /// Let the allocations take as long as they need to move.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub no_deadline: Option<bool>,
    /// Leave the allocations of system jobs running.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub ignore_system: Option<bool>,
    /// Keep the node ineligible once the drain is done.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub keep_ineligible: Option<bool>,
    /// A message stored with the drain.
    #[arg(long = "m", value_name = "message")]
    pub message: Option<String>,
    /// Metadata stored with the drain, `key=value`; repeatable.
    #[arg(long, value_name = "key=value")]
    pub meta: Vec<String>,
    /// Follow a drain already set instead of changing it.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub monitor: Option<bool>,
    /// Drain the node of the agent asked.
    #[arg(long = "self", num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub this: Option<bool>,
    /// The node, by ID or prefix.
    #[arg(value_name = "node")]
    pub args: Vec<String>,
}

/// The environment a command reads its variables from.
pub type Env<'a> = &'a dyn Fn(&str) -> Option<String>;

/// The client for the global options, and the current-thread runtime its
/// requests run on; the error is the line to print.
// coverage-exempt: OS glue; building a current-thread runtime fails only when
// the OS refuses its I/O driver, which no test can arrange (the client error
// is tested by unusable_tls_files_are_client_errors).
#[cfg_attr(coverage_nightly, coverage(off))]
fn connect(global: &Global, env: Env<'_>) -> Result<(Runtime, Client), String> {
    let client = Client::new(global.config(env)).map_err(|e| format!("{ERR_CLIENT} {e}"))?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("{ERR_CLIENT} {e}"))?;
    Ok((rt, client))
}

/// Prefix of an error building the client or its runtime (unreadable TLS
/// files), followed by the error.
///
/// Provisional: no recording uses TLS.
pub const ERR_CLIENT: &str = "Error initializing client:";

/// `GET <path>` of a list: its items and the next page's token. The error
/// is the line to print, `what` and the error.
fn get_list(
    rt: &Runtime,
    client: &Client,
    path: &str,
    query: &[(&str, String)],
    what: &str,
) -> Result<(Vec<Value>, Option<String>), String> {
    let resp = rt
        .block_on(client.get(path, query))
        .map_err(|e| format!("{what} {e}"))?;
    // The decode error's text is provisional: no recording has a body that
    // is no JSON array.
    let items = serde_json::from_slice(&resp.body).map_err(|e| format!("{what} {e}"))?;
    Ok((items, resp.next_token))
}

/// `GET <path>` with `query`: the body as JSON. The error is the line to
/// print, `what` and the error.
fn get_value(
    rt: &Runtime,
    client: &Client,
    path: &str,
    query: &[(&str, String)],
    what: &str,
) -> Result<Value, String> {
    answer(rt.block_on(client.get(path, query)), what)
}

/// An answer's body as JSON; the error is the line to print, `what` and
/// the error.
fn answer(resp: Result<Response, ApiError>, what: &str) -> Result<Value, String> {
    let resp = resp.map_err(|e| format!("{what} {e}"))?;
    // The decode error's text is provisional, as for the lists.
    serde_json::from_slice(&resp.body).map_err(|e| format!("{what} {e}"))
}

/// `PUT <path>` with `body`, in the namespace `ns` of a lookup
/// ([`lookup::ns_query`]): the answer as JSON; the error is the line to
/// print, `what` and the error.
fn put(
    (rt, client): &(Runtime, Client),
    path: &str,
    ns: &str,
    body: Option<&Value>,
    what: &str,
) -> Result<Value, String> {
    answer(
        rt.block_on(client.put(path, &lookup::ns_query(ns), body)),
        what,
    )
}

/// Follows a write's evaluation `eval` with the monitor and returns its
/// exit code. Provisional (CLI core plan Q19): an answer without an
/// evaluation ends at once with 0.
fn follow(
    (rt, client): &(Runtime, Client),
    eval: &str,
    verbose: Option<bool>,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    if eval.is_empty() {
        return 0;
    }
    rt.block_on(monitor(client, eval, verbose == Some(true), out, err, env))
}

/// What `-detach` prints in place of the monitor: `head`, then the
/// evaluation ID (`cli-phase1-flags/scale-detach`, `revert-detach`,
/// `periodic-force-detach`).
fn detached(head: &str, eval: &str, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    match writeln!(out, "{head}{EVAL_ID} {eval}") {
        Ok(()) => 0,
        Err(e) => report(err, &e.to_string()),
    }
}

/// The items of a list body, newest first (CLI core plan Q14); a body that
/// is no list has none.
fn newest(list: &Value) -> Vec<Value> {
    crate::lookup::newest_first(list.as_array().map_or(&[], Vec::as_slice))
}

/// What `-json` or `-t` print for `value` (an item or a list of them) as
/// the reference's Go type `ty`; `None` for a table.
fn formatted(format: &Format, value: &Value, ty: &str) -> Option<Result<String, String>> {
    match format {
        Format::Table => None,
        Format::Json => Some(Ok(output::go_json(value, Some(ty)))),
        Format::Template(t) => Some(output::render_template(t, &output::fill(value, Some(ty)))),
    }
}

/// Connects and looks the job `prefix` up ([`lookup::job_id`], with
/// `filter` when given): the connection, the job's ID and its namespace.
fn job_lookup(
    global: &Global,
    prefix: &str,
    filter: Option<&str>,
    env: Env<'_>,
) -> Result<((Runtime, Client), String, String), CliError> {
    let conn = connect(global, env).map_err(CliError::Failed)?;
    let ns = global.config(env).namespace;
    let tz = status::time_zone(env);
    let (id, ns) = conn
        .0
        .block_on(lookup::job_id(&conn.1, prefix, filter, ns.as_deref(), &tz))?;
    Ok((conn, id, ns))
}

/// Connects, looks the node `prefix` up ([`lookup::node_id`]) and reads it,
/// as `node eligibility` and `node drain` do before they write
/// (`cli-nodes/eligibility-enable`, `drain-detach`): the connection, the
/// node's ID and the node. With `None` (`-self`) the prefix is the agent's
/// own node ID (`cli-phase1-flags/eligibility-self`, `drain-self`).
fn node_lookup(
    global: &Global,
    prefix: Option<&str>,
    env: Env<'_>,
) -> Result<((Runtime, Client), String, Value), CliError> {
    let conn = connect(global, env).map_err(CliError::Failed)?;
    let prefix = match prefix {
        Some(p) => p.to_owned(),
        None => node_status::self_id(&conn.0, &conn.1).map_err(CliError::Failed)?,
    };
    let id = conn.0.block_on(lookup::node_id(&conn.1, &prefix, true))?;
    let path = format!("/v1/node/{id}");
    let node =
        get_value(&conn.0, &conn.1, &path, &[], ERR_QUERYING_NODES).map_err(CliError::Failed)?;
    Ok((conn, id, node))
}

/// The node a node write names: its one argument, or with `-self` (`this`)
/// none, which [`node_lookup`] reads as the agent's own node. Any other
/// argument count prints [`ERR_ONE_ARG`] `<node>`; the error is the exit
/// code.
fn node_arg<'a>(
    args: &'a [String],
    this: Option<bool>,
    err: &mut dyn Write,
) -> Result<Option<&'a str>, u8> {
    match (args, this == Some(true)) {
        ([prefix], false) => Ok(Some(prefix)),
        ([], true) => Ok(None),
        _ => Err(report(err, &format!("{ERR_ONE_ARG} <node>"))),
    }
}

/// `-meta key=value` pairs as a map; a pair without `=` gets an empty
/// value (provisional, Q24).
fn meta_map(pairs: &[String]) -> serde_json::Map<String, Value> {
    pairs
        .iter()
        .map(|m| {
            let (k, v) = m.split_once('=').unwrap_or((m, ""));
            (k.to_owned(), v.into())
        })
        .collect()
}

/// Prints `text` on stdout, then, with hints on, the hint `hint` names:
/// its text and the Web UI page.
fn finish(
    text: &str,
    hint: Option<(&str, &str)>,
    (rt, client): &(Runtime, Client),
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    if let Err(e) = write!(out, "{text}") {
        return report(err, &e.to_string());
    }
    if let Some((what, page)) = hint
        && output::hints_on(env)
        && let Some(base) = rt.block_on(output::ui_base(client))
    {
        output::hint(err, what, &format!("{base}/ui/{page}"));
    }
    0
}

/// A table cell: a string as it is, a missing value empty, any other value
/// as its JSON text (`50`, `false`).
pub(crate) fn cell(item: &Value, key: &str) -> String {
    match item.get(key) {
        Some(Value::String(s)) => s.clone(),
        None | Some(Value::Null) => String::new(),
        Some(v) => v.to_string(),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read};
    use std::net::{TcpListener, TcpStream};

    /// The methods a request line may start with.
    const METHODS: [&[u8]; 7] = [
        b"GET ",
        b"HEAD ",
        b"POST ",
        b"PUT ",
        b"DELETE ",
        b"OPTIONS ",
        b"PATCH ",
    ];

    /// Reads the request head off `stream`; false for a stray connection
    /// that starts no HTTP request, such as a Raft peer of a cluster test
    /// dialing a port the OS gave this server again.
    fn read_head(stream: &TcpStream) -> bool {
        // A stray that sends too little is dropped, not waited on.
        let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(5)));
        let mut reader = BufReader::new(stream);
        let mut word = Vec::new();
        // A read error leaves no method and a space in `word`.
        let _ = (&mut reader).take(8).read_until(b' ', &mut word);
        let http = METHODS.contains(&word.as_slice());
        let mut line = Vec::new();
        while http && reader.read_until(b'\n', &mut line).is_ok_and(|n| n > 2) {
            line.clear();
        }
        http
    }

    /// Answers one request per body with 200 and the body; returns the
    /// address. A body may start with a status line (`HTTP/1.1 500 x`).
    /// A stray connection takes no body. After the last body every
    /// connection is accepted and dropped.
    pub(crate) fn serve(bodies: Vec<&'static str>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for body in bodies {
                let mut stream = loop {
                    let (stream, _) = listener.accept().unwrap();
                    if read_head(&stream) {
                        break stream;
                    }
                };
                let (status, body) = body
                    .strip_prefix("HTTP/1.1 ")
                    .and_then(|b| b.split_once("\r\n"))
                    .unwrap_or(("200 OK", body));
                // A body may start with header lines, ended by a blank line.
                let (head, body) = body.split_at(body.find("\r\n\r\n").map_or(0, |i| i + 2));
                let body = body.trim_start_matches("\r\n");
                write!(
                    stream,
                    "HTTP/1.1 {status}\r\n{head}content-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
            // Stay bound, as a released port may go to another test: accept
            // and drop after reading the request, so a later request sees a
            // closed connection, not a reset.
            for stream in listener.incoming().flatten() {
                read_head(&stream);
            }
        });
        addr
    }

    // req: CLI-002 (the fake server drops a stray binary connection, or one
    // that sends nothing, without a panic and without taking a body)
    #[test]
    fn a_stray_connection_takes_no_body() {
        let addr = serve(vec!["ok"]);
        let host = addr.trim_start_matches("http://");
        let mut stray = TcpStream::connect(host).unwrap();
        stray
            .write_all(&[0x52, 0x82, 0xa3, 0xff, 0x00, 0x01, 0x02, 0x03, 0x04])
            .unwrap();
        drop(TcpStream::connect(host).unwrap());
        let mut client = TcpStream::connect(host).unwrap();
        client
            .write_all(b"GET /v1/x HTTP/1.1\r\nhost: x\r\n\r\n")
            .unwrap();
        let mut answer = String::new();
        client.read_to_string(&mut answer).unwrap();
        assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
        assert!(answer.ends_with("\r\n\r\nok"), "{answer}");
    }

    fn job_list(body: &'static str, out: &mut dyn Write) -> (u8, String) {
        let addr = serve(vec![body]);
        let mut err = Vec::new();
        let args = JobStatusArgs::default();
        let code = job_status(
            &args,
            &|k| (k == "NOMAD_ADDR").then(|| addr.clone()),
            out,
            &mut err,
        );
        (code, String::from_utf8(err).unwrap())
    }

    // req: CLI-002 (an empty job list; the error texts of a job list)
    #[test]
    fn empty_and_broken_job_lists() {
        let mut out = Vec::new();
        assert_eq!(job_list("[]", &mut out), (0, String::new()));
        assert_eq!(String::from_utf8(out).unwrap(), "No running jobs\n");

        let (code, err) = job_list("{}", &mut Vec::new());
        assert_eq!(code, 1);
        assert!(
            err.starts_with("Error querying jobs: invalid type"),
            "{err}"
        );

        let mut err = Vec::new();
        let code = status(
            &StatusArgs::default(),
            &|k| (k == "NOMAD_ADDR").then(|| "nope://x".to_owned()),
            &mut Vec::new(),
            &mut err,
        );
        assert_eq!(
            (code, String::from_utf8(err).unwrap()),
            (
                1,
                "Error querying jobs: Get \"nope://x/v1/jobs\": unsupported protocol scheme \"nope\"\n"
                    .to_owned()
            )
        );

        let (code, err) = job_list("[]", &mut Broken);
        assert_eq!((code, err.as_str()), (1, "closed\n"));
        Broken.flush().unwrap();
    }

    // req: CLI-003 (the hint after the job list names the CLI's address;
    // none with hints off, cli-basics/hints-on, hints-off)
    #[test]
    fn job_list_hint_names_the_address() {
        let addr = serve(vec!["[]", "{}"]);
        let env = |k: &str| (k == "NOMAD_ADDR").then(|| format!("{addr}/"));
        let mut err = Vec::new();
        assert_eq!(
            status(&StatusArgs::default(), &env, &mut Vec::new(), &mut err),
            0
        );
        assert_eq!(
            String::from_utf8(err).unwrap(),
            format!("\n\n==> {HINT_JOBS}: {addr}/ui/jobs\n")
        );

        let addr = serve(vec!["[]"]);
        let env = |k: &str| match k {
            "NOMAD_ADDR" => Some(addr.clone()),
            "NOMAD_CLI_SHOW_HINTS" => Some("0".into()),
            _ => None,
        };
        let mut err = Vec::new();
        assert_eq!(
            status(&StatusArgs::default(), &env, &mut Vec::new(), &mut err),
            0
        );
        assert_eq!(err, b"");
    }

    #[test]
    fn unusable_tls_files_are_client_errors() {
        let args = StatusArgs {
            global: Global {
                ca_cert: Some("/nonexistent/ca.pem".into()),
                ..Global::default()
            },
            ..StatusArgs::default()
        };
        let mut err = Vec::new();
        assert_eq!(status(&args, &|_| None, &mut Vec::new(), &mut err), 1);
        let err = String::from_utf8(err).unwrap();
        assert!(
            err.starts_with("Error initializing client: /nonexistent/ca.pem"),
            "{err}"
        );
    }

    use crate::Outcome::{self, Exit};

    /// `ronin <args>` against an agent answering `bodies`, hints on:
    /// exit code, stdout, stderr.
    fn ronin(args: &[&str], bodies: Vec<&'static str>) -> (Outcome, String, String) {
        let addr = serve(bodies);
        ronin_env(args, &|k| (k == "NOMAD_ADDR").then(|| addr.clone()))
    }

    /// `ronin <args>` with `env`: exit code, stdout, stderr.
    fn ronin_env(args: &[&str], env: Env<'_>) -> (Outcome, String, String) {
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let words = std::iter::once("ronin").chain(args.iter().copied());
        let code = crate::run(words, env, &mut std::io::empty(), &mut out, &mut err);
        (
            code,
            String::from_utf8(out).unwrap(),
            String::from_utf8(err).unwrap(),
        )
    }

    /// `ronin <args>` against an agent answering `body`, hints off.
    fn quiet(args: &[&str], body: &'static str) -> (Outcome, String, String) {
        let addr = serve(vec![body]);
        ronin_env(args, &|k| match k {
            "NOMAD_ADDR" => Some(addr.clone()),
            "NOMAD_CLI_SHOW_HINTS" => Some("0".into()),
            _ => None,
        })
    }

    // req: CLI-002 (an empty job list prints No running jobs and the hint,
    // cli-lists/empty-status)
    #[test]
    fn empty_job_list() {
        let (code, out, err) = ronin(&["job", "status"], vec!["[]", "{}"]);
        assert_eq!((code, out.as_str()), (Exit(0), "No running jobs\n"));
        assert!(
            err.starts_with(&format!("\n\n==> {HINT_JOBS}: http://")),
            "{err}"
        );
    }

    // req: CLI-002 (an empty evaluation list prints No evals found and no
    // hint, cli-lists/empty-eval-list)
    #[test]
    fn empty_eval_list() {
        let (code, out, err) = ronin(&["eval", "list"], vec!["[]"]);
        assert_eq!(
            (code, out.as_str(), err.as_str()),
            (Exit(0), "No evals found\n", "")
        );
    }

    // req: CLI-002 (the eval list flags become the query; a failed list
    // request names what it lists)
    #[test]
    fn list_requests_and_their_errors() {
        let env = |k: &str| (k == "NOMAD_ADDR").then(|| "nope://x".to_owned());
        let scheme = "unsupported protocol scheme \"nope\"\n";
        for (args, want) in [
            (
                &[
                    "eval",
                    "list",
                    "-filter",
                    "a==b",
                    "-page-token",
                    "t",
                    "-per-page",
                    "2",
                ][..],
                "Error querying evaluations: Get \"nope://x/v1/evaluations?filter=a%3D%3Db&next_token=t&per_page=2\": ",
            ),
            (
                &["node", "status"],
                "Error querying nodes: Get \"nope://x/v1/nodes\": ",
            ),
            (
                &[
                    "node",
                    "status",
                    "-os",
                    "-filter",
                    "a==b",
                    "-page-token",
                    "t",
                    "-per-page",
                    "2",
                ],
                "Error querying nodes: Get \"nope://x/v1/nodes?filter=a%3D%3Db&next_token=t&os=true&per_page=2\": ",
            ),
            (
                &["job", "status", "web"],
                "Error querying jobs: Get \"nope://x/v1/jobs?per_page=20&prefix=web\": ",
            ),
        ] {
            assert_eq!(
                ronin_env(args, &env),
                (Exit(1), String::new(), format!("{want}{scheme}"))
            );
        }
    }

    // req: CLI-002 (job status <id> looks the prefix up; no match is an
    // error)
    #[test]
    fn job_prefix_lookup() {
        let (code, out, err) = quiet(&["job", "status", "web"], "[]");
        assert_eq!((code, out.as_str()), (Exit(1), ""));
        assert_eq!(err, "No job(s) with prefix or ID \"web\" found\n");
        // A failed read after the lookup names what failed.
        for cmd in ["status", "allocs", "deployments"] {
            let (code, _, err) = quiet(&["job", cmd, "web"], r#"[{"ID":"web"}]"#);
            assert_eq!(code, Exit(1));
            assert!(
                err.starts_with("Error querying job: Get \""),
                "{cmd}: {err}"
            );
            let (code, _, err) = quiet(&["job", cmd, "web"], "[]");
            assert_eq!(
                (code, err.as_str()),
                (Exit(1), "No job(s) with prefix or ID \"web\" found\n")
            );
            // Both format flags fail before any request: nothing listens.
            let (code, _, err) = ronin_env(&["job", cmd, "-json", "-t", "x", "web"], &|_| None);
            assert_eq!(
                (code, err),
                (Exit(1), format!("{}\n", output::ERR_BOTH_FORMATS))
            );
        }
        for cmd in ["allocs", "deployments"] {
            for args in [&["job", cmd][..], &["job", cmd, "a", "b"]] {
                let (code, _, err) = ronin_env(args, &|_| None);
                assert_eq!((code, err), (Exit(1), format!("{ERR_JOB_ARG}\n")));
            }
        }
        // -ui is accepted and opens nothing.
        assert_eq!(quiet(&["status", "-ui"], "[]").0, Exit(0));
    }

    // req: CLI-003 (table cells: short node IDs, placement failures, a
    // missing value; format errors after the request)
    #[test]
    fn list_cells_and_format_errors() {
        let (code, out, _) = quiet(
            &["eval", "list"],
            r#"[{"ID":"0123456789","NodeID":"abcdefghij","FailedTGAllocs":{"g":{}}}]"#,
        );
        assert_eq!(code, Exit(0));
        assert_eq!(
            out.lines()
                .nth(1)
                .unwrap()
                .split_whitespace()
                .collect::<Vec<_>>(),
            ["01234567", "abcdefgh", "true"]
        );
        let (code, out, _) = quiet(
            &["eval", "list", "-verbose"],
            r#"[{"NodeID":"abcdefghij","FailedTGAllocs":{}}]"#,
        );
        assert_eq!(code, Exit(0));
        assert_eq!(
            out.lines()
                .nth(1)
                .unwrap()
                .split_whitespace()
                .collect::<Vec<_>>(),
            ["abcdefghij", "false"]
        );
        let (_, out, _) = quiet(&["node", "status"], r#"[{"NodeClass":"gpu"}]"#);
        assert!(out.contains("  gpu  "), "{out}");
        let (code, out, err) = ronin(&["node", "status"], vec!["[]", "{}"]);
        assert_eq!(code, Exit(0));
        assert!(
            out.starts_with("ID  Node Pool  DC  Name  Class  Drain"),
            "{out}"
        );
        assert!(err.contains(HINT_NODES), "{err}");
        let (code, _, err) = quiet(&["node", "status", "-json", "-t", "x"], "[]");
        assert_eq!(
            (code, err.as_str()),
            (
                Exit(1),
                "Both json and template formatting are not allowed\n"
            )
        );
        let (code, _, err) = quiet(&["eval", "list", "-json", "-t", "x"], "[]");
        assert_eq!(
            (code, err.as_str()),
            (
                Exit(1),
                "Both json and template formatting are not allowed\n"
            )
        );
        assert_eq!(
            quiet(&["node", "status", "-json"], "[]"),
            (Exit(0), "[]\n".to_owned(), String::new())
        );
        let (code, _, err) = quiet(&["node", "status", "-t", "{{"], "[]");
        assert_eq!(code, Exit(1));
        assert!(err.starts_with("Error formatting the data:"), "{err}");
        let (code, _, err) = quiet(&["eval", "list", "-t", "{{"], "[]");
        assert_eq!(code, Exit(1));
        assert!(err.starts_with("Error formatting the data:"), "{err}");
    }

    // req: CLI-002 (unusable TLS files fail every list before a request)
    #[test]
    fn list_client_errors() {
        let ca = "-ca-cert=/nonexistent";
        for args in [
            &["eval", "list", ca][..],
            &["node", "status", ca],
            &["job", "status", ca, "x"],
        ] {
            let (code, _, err) = ronin_env(args, &|_| None);
            assert_eq!(code, Exit(1));
            assert!(err.starts_with("Error initializing client:"), "{err}");
        }
    }

    // req: CLI-003 (the list tables' optional columns and the pagination
    // footer, cli-lists/status-all-namespaces, node-status-verbose,
    // eval-list-per-page)
    #[test]
    fn optional_columns_and_footer() {
        let addr = serve(vec![
            r#"[{"ID":"web","Namespace":"ns","Type":"batch","Priority":50,"Status":"running","SubmitTime":0}]"#,
        ]);
        let env = |k: &str| match k {
            "NOMAD_ADDR" => Some(addr.clone()),
            "NOMAD_CLI_SHOW_HINTS" => Some("0".into()),
            "TZ" => Some(String::new()),
            _ => None,
        };
        let (code, out, _) = ronin_env(&["status", "-namespace=*"], &env);
        assert_eq!(code, Exit(0));
        assert_eq!(
            out.lines().nth(1).unwrap(),
            "web  ns         batch  50        running  1970-01-01T00:00:00Z"
        );
        // Without TZ the system's zone applies; the date is there.
        let (_, out, _) = quiet(&["status"], r#"[{"ID":"web","SubmitTime":0}]"#);
        assert!(out.contains("web  "), "{out}");
        let (_, out, _) = quiet(
            &["node", "status", "-verbose"],
            r#"[{"ID":"0123456789","Address":"10.0.0.1","Version":"2.0.7"}]"#,
        );
        assert_eq!(
            out.lines()
                .nth(1)
                .unwrap()
                .split_whitespace()
                .collect::<Vec<_>>(),
            ["0123456789", "<none>", "10.0.0.1", "2.0.7"]
        );
        let (_, out, _) = quiet(
            &["eval", "list", "-per-page", "1"],
            "X-Nomad-NextToken: 9.x\r\n\r\n[{\"ID\":\"0123456789\"}]",
        );
        assert!(out.contains("  <none>  "), "{out}");
        assert!(
            out.ends_with(&format!(
                "\n\n{PAGINATED}\n\nnomad eval list -per-page 1 -page-token 9.x\n"
            )),
            "{out}"
        );
    }

    /// `ronin <args>` against an agent answering `bodies`, hints off.
    fn quiet_all(args: &[&str], bodies: Vec<&'static str>) -> (Outcome, String, String) {
        let addr = serve(bodies);
        ronin_env(args, &|k| match k {
            "NOMAD_ADDR" => Some(addr.clone()),
            "NOMAD_CLI_SHOW_HINTS" => Some("0".into()),
            _ => None,
        })
    }

    /// The two-character IDs starting with `p` that begin a line of `out`,
    /// in order.
    fn ids(out: &str, p: char) -> String {
        out.lines()
            .filter_map(|l| l.split_whitespace().next())
            .filter(|w| w.len() == 2 && w.starts_with(p))
            .collect()
    }

    const WEB: &str = r#"[{"ID":"web","Namespace":"default"}]"#;
    const ALLOCS: &str =
        r#"[{"ID":"a2","CreateIndex":2},{"ID":"a3","CreateIndex":3},{"ID":"a1","CreateIndex":1}]"#;
    const EVALS: &str =
        r#"[{"ID":"e2","CreateIndex":2},{"ID":"e1","CreateIndex":1},{"ID":"e3","CreateIndex":3}]"#;

    // req: CLI-003 (lists print newest first by CreateIndex, whatever order
    // the agent sends; CLI core plan Q14)
    #[test]
    fn lists_sort_newest_first() {
        let (code, out, _) = quiet_all(&["job", "allocs", "web"], vec![WEB, "{}", ALLOCS]);
        assert_eq!((code, ids(&out, 'a')), (Exit(0), "a3a2a1".into()), "{out}");
        let deps = r#"[{"ID":"d1","CreateIndex":1},{"ID":"d3","CreateIndex":3},{"ID":"d2","CreateIndex":2}]"#;
        let (code, out, _) = quiet_all(&["job", "deployments", "web"], vec![WEB, deps]);
        assert_eq!((code, ids(&out, 'd')), (Exit(0), "d3d2d1".into()), "{out}");
        let (code, out, _) = quiet_all(
            &["job", "status", "-verbose", "web"],
            vec![WEB, r#"{"ID":"web"}"#, ALLOCS, EVALS, "null", "{}"],
        );
        assert_eq!(code, Exit(0), "{out}");
        assert_eq!(
            (ids(&out, 'a'), ids(&out, 'e')),
            ("a3a2a1".into(), "e3e2e1".into())
        );
        let (code, out, _) = quiet(&["eval", "list"], EVALS);
        assert_eq!((code, ids(&out, 'e')), (Exit(0), "e3e2e1".into()), "{out}");
    }

    // req: CLI-003 (job deployments -latest, -json and -t; a job without a
    // deployment; job allocs -t; job status -t names the aggregate's type,
    // cli-job-reads/job-status-template)
    #[test]
    fn job_read_formats() {
        let dep =
            r#"{"ID":"0123456789","JobID":"web","TaskGroups":{"g":{"RequireProgressBy":"x"}}}"#;
        let (code, out, _) = quiet_all(
            &["job", "deployments", "-latest", "-verbose", "web"],
            vec![WEB, dep],
        );
        assert_eq!(code, Exit(0));
        assert!(
            out.starts_with("ID          = 0123456789\nJob ID      = web\n"),
            "{out}"
        );
        // A deadline that is no time prints empty.
        assert_eq!(out.lines().last().unwrap().trim_end(), "g", "{out}");
        let (code, out, _) =
            quiet_all(&["job", "deployments", "-latest", "web"], vec![WEB, "null"]);
        assert_eq!((code, out.as_str()), (Exit(0), ""));
        let (code, out, _) = quiet_all(
            &["job", "deployments", "-latest", "-json", "web"],
            vec![WEB, "null"],
        );
        assert_eq!((code, out.as_str()), (Exit(0), "null\n"));
        let (code, out, _) = quiet_all(
            &[
                "job",
                "deployments",
                "-t",
                "{{range .}}{{.ID}}{{end}}",
                "web",
            ],
            vec![WEB, r#"[{"ID":"d1"}]"#],
        );
        assert_eq!((code, out.as_str()), (Exit(0), "d1\n"));
        let (code, _, err) = quiet_all(&["job", "deployments", "-t", "{{", "web"], vec![WEB, "[]"]);
        assert_eq!(code, Exit(1));
        assert!(err.starts_with("Error formatting the data:"), "{err}");
        let (code, out, _) = quiet_all(
            &[
                "job",
                "allocs",
                "-t",
                "{{range .}}{{.ID}}{{end}}",
                "-all",
                "web",
            ],
            vec![WEB, "{}", ALLOCS],
        );
        assert_eq!((code, out.as_str()), (Exit(0), "a3a2a1\n"));
        let (code, _, err) =
            quiet_all(&["job", "allocs", "-t", "{{", "web"], vec![WEB, "{}", "[]"]);
        assert_eq!(code, Exit(1));
        assert!(err.starts_with("Error formatting the data:"), "{err}");
        let reads = vec![WEB, "{}", "{}", "[]", "null", "[]"];
        let (code, _, err) = quiet_all(&["job", "status", "-t", "{{.ID}}", "web"], reads.clone());
        assert_eq!(code, Exit(1));
        assert!(
            err.ends_with(&format!("in type {JOB_JSON_TYPE}\n")),
            "{err}"
        );
        let (code, out, _) = quiet_all(&["job", "status", "-json", "web"], reads);
        assert_eq!(code, Exit(0));
        assert!(out.contains("\"LatestDeployment\": null,"), "{out}");
    }

    const ALLOC: &str = r#"{"ID":"0123456789abcdef","EvalID":"fedcba9876543210","Name":"web.g[0]","Job":{"Version":3},"DeploymentID":"d0123456789","DeploymentStatus":{"Healthy":false},"TaskStates":{"t":{"State":"running","StartedAt":"x","Events":[{"Type":"Started","Time":0,"DisplayMessage":"Task started by client"}]}}}"#;
    const ALLOC_STUB: &str = r#"[{"ID":"0123456789abcdef","Namespace":"default"}]"#;

    // req: CLI-002 (alloc status prints the server-side sections when its
    // client routes fail, and leaves out what needs them; CLI core plan Q12)
    #[test]
    fn client_routes_failing() {
        let fail = "HTTP/1.1 500 x\r\nno client";
        for (checks, stats) in [(fail, fail), ("null", fail)] {
            let (code, out, err) = ronin(
                &["alloc", "status", "0123"],
                vec![ALLOC_STUB, ALLOC, checks, stats, "{}"],
            );
            assert_eq!(code, Exit(0), "{err}");
            assert!(out.contains("Job Version         = 3\n"), "{out}");
            assert!(out.contains("Deployment Health   = unhealthy\n"), "{out}");
            assert!(
                out.contains("\nTask \"t\" is \"running\"\n\nTask Events:\nStarted At     = N/A\n"),
                "{out}"
            );
            assert!(out.contains("Recent Events:\nTime"), "{out}");
            assert!(!out.contains("Task Resources"), "{out}");
            assert!(err.contains(HINT_ALLOC), "{err}");
            assert!(err.ends_with("/ui/allocations/0123456789abcdef\n"), "{err}");
        }
        // Nothing answers the client routes, nor the hint's read: no hint.
        let (code, out, err) = ronin(&["alloc", "status", "0123"], vec![ALLOC_STUB, ALLOC]);
        assert_eq!((code, err.as_str()), (Exit(0), ""));
        assert!(out.contains("Recent Events:"), "{out}");
    }

    const NODE_STUB: &str = r#"[{"ID":"0123456789abcdef"}]"#;
    const NODE: &str = r#"{"ID":"0123456789abcdef","Name":"n1","NodePool":"default","Datacenter":"dc1","Drain":false,"SchedulingEligibility":"eligible","Status":"ready","HostVolumes":{"b":{},"a":{}},"Drivers":{"raw_exec":{"Detected":true,"Healthy":false},"exec":{"Detected":true,"Healthy":true},"qemu":{"Detected":false,"Healthy":true}},"Events":[{"Message":"Node registered","Subsystem":"Cluster","Timestamp":"2000-01-01T00:00:00Z"},{"Message":"m","Subsystem":"Drain","Timestamp":"2000-01-01T00:00:01Z","Details":{"k":"v"}}],"NodeResources":{"Cpu":{"CpuShares":4000},"Memory":{"MemoryMB":1024},"Disk":{"DiskMB":2048}},"Attributes":{"unique.storage.volume":"overlay"},"Meta":{"m":"1"}}"#;
    const NODE_ALLOCS: &str = r#"[{"ID":"a1234567-0000","NodeID":"0123456789abcdef","TaskGroup":"g","JobVersion":0,"DesiredStatus":"run","ClientStatus":"running","CreateIndex":2,"CreateTime":0,"ModifyTime":0,"Resources":{"CPU":100,"MemoryMB":64,"DiskMB":300}},{"ID":"b1234567-0000","ClientStatus":"complete","CreateIndex":1,"Resources":{"CPU":7,"MemoryMB":7,"DiskMB":7}}]"#;
    const HOST_STATS: &str =
        r#"{"Uptime":3725,"CPUTicksConsumed":12.4,"Memory":{"Used":1048576,"Total":2147483648}}"#;
    const ALLOC_STATS: &str =
        r#"{"ResourceUsage":{"CpuStats":{"TotalTicks":3},"MemoryStats":{"RSS":2097152}}}"#;
    const NODE_KEYS: &str = "ID              = 0123456789abcdef\n\
                             Name            = n1\n\
                             Node Pool       = default\n\
                             Class           = <none>\n\
                             DC              = dc1\n\
                             Drain           = false\n\
                             Eligibility     = eligible\n\
                             Status          = ready\n\
                             CSI Controllers = <none>\n\
                             CSI Drivers     = <none>\n";

    /// `ronin node status <args>` in UTC with hints on.
    fn node(args: &[&str], bodies: Vec<&'static str>) -> (Outcome, String, String) {
        let addr = serve(bodies);
        let args: Vec<&str> = ["node", "status"].iter().chain(args).copied().collect();
        ronin_env(&args, &|k| match k {
            "NOMAD_ADDR" => Some(addr.clone()),
            "TZ" => Some("UTC".into()),
            _ => None,
        })
    }

    // req: CLI-003 (node status <id>: every section, sums over the live
    // allocations, cli-nodes/node-status, node-status-alloc)
    #[test]
    fn node_status_sections() {
        let (code, out, err) = node(
            &["0123"],
            vec![NODE_STUB, NODE, NODE_ALLOCS, HOST_STATS, ALLOC_STATS, "{}"],
        );
        assert_eq!(code, Exit(0), "{err}");
        let head = format!(
            "{NODE_KEYS}Uptime          = 1h2m5s\n\
             Host Volumes    = a,b\n\
             Host Networks   = <none>\n\
             CSI Volumes     = <none>\n\
             Driver Status   = exec\n\n\
             Node Events\n\
             Time                  Subsystem  Message\n\
             2000-01-01T00:00:01Z  Drain      m\n\
             2000-01-01T00:00:00Z  Cluster    Node registered\n\n\
             Allocated Resources\n\
             CPU           Memory          Disk             Alloc Count\n\
             100/4000 MHz  64 MiB/1.0 GiB  300 MiB/2.0 GiB  1\n\n\
             Allocation Resource Utilization\n\
             CPU         Memory\n\
             3/4000 MHz  2.0 MiB/1.0 GiB\n\n\
             Host Resource Utilization\n\
             CPU          Memory           Disk\n\
             12/4000 MHz  1.0 MiB/2.0 GiB  (overlay)\n\n\
             Allocations\n\
             ID        Node ID   Task Group  Version  Desired  Status    Created"
        );
        assert!(out.starts_with(&head), "{out}");
        assert!(out.contains("\na1234567  01234567  g "), "{out}");
        assert!(out.contains("\nb1234567 "), "{out}");
        assert!(out.contains(" complete "), "{out}");
        assert!(err.ends_with("/ui/clients/0123456789abcdef\n"), "{err}");
    }

    // req: CLI-002 (node status prints the server-side sections when the
    // client's stats fail, and leaves out the host section and the Uptime;
    // CLI core plan Q20)
    #[test]
    fn client_stats_failing() {
        let fail = "HTTP/1.1 500 x\r\nno client";
        let (code, out, err) = node(
            &["0123"],
            vec![NODE_STUB, NODE, NODE_ALLOCS, fail, fail, "{}"],
        );
        assert_eq!(code, Exit(0), "{err}");
        assert!(out.starts_with(NODE_KEYS), "{out}");
        assert!(!out.contains("Uptime"), "{out}");
        assert!(!out.contains("Host Resource Utilization"), "{out}");
        assert!(
            out.contains("Allocation Resource Utilization\nCPU         Memory\n0/4000 MHz  0 B/1.0 GiB\n\nAllocations\n"),
            "{out}"
        );
        assert!(
            err.contains("View client details and metrics in the Web UI"),
            "{err}"
        );
        assert!(err.ends_with("/ui/clients/0123456789abcdef\n"), "{err}");
    }

    // req: CLI-003 (node status -verbose and -short, cli-nodes/node-status-verbose,
    // node-status-short)
    #[test]
    fn node_status_verbose_and_short() {
        let (code, out, _) = node(
            &["-verbose", "0123"],
            vec![NODE_STUB, NODE, "[]", HOST_STATS, "{}"],
        );
        assert_eq!(code, Exit(0));
        assert!(out.starts_with(&format!("{NODE_KEYS}Uptime          = 1h2m5s\n\nDrivers\nDriver    Detected  Healthy  Message  Time\nexec      true      true     <none>   \n")), "{out}");
        assert!(
            out.contains("Message          Details\n2000-01-01T00:00:01Z  Drain      m "),
            "{out}"
        );
        assert!(
            out.contains(" k: v\n2000-01-01T00:00:00Z  Cluster    Node registered  <none>\n"),
            "{out}"
        );
        assert!(out.ends_with("Allocations\nNo allocations placed\n\nAttributes\nunique.storage.volume = overlay\n\nMeta\nm = 1\n"), "{out}");
        let (code, out, err) = node(&["-short", "0123"], vec![NODE_STUB, NODE, "[]", "{}"]);
        assert_eq!(code, Exit(0), "{err}");
        assert_eq!(
            out,
            format!(
                "{NODE_KEYS}Host Volumes    = a,b\nHost Networks   = <none>\nCSI Volumes     = <none>\nDrivers         = exec\n\nAllocations\nNo allocations placed\n"
            )
        );
        assert!(err.ends_with("/ui/clients/0123456789abcdef\n"), "{err}");
    }

    // req: CLI-001 (node status -self looks up the agent's node,
    // stats.client.node_id of /v1/agent/self, fixtures/api agent recording;
    // an agent without a client fails, CLI core plan Q20)
    #[test]
    fn node_status_self() {
        let agent = r#"{"stats":{"client":{"node_id":"0123456789abcdef"}}}"#;
        let (code, out, _) = node(&["-self", "-short"], vec![agent, NODE_STUB, NODE, "[]"]);
        assert_eq!(code, Exit(0));
        assert!(out.starts_with(NODE_KEYS), "{out}");
        let (code, out, err) = node(&["-self"], vec![r#"{"stats":"<volatile>"}"#]);
        assert_eq!((code, out.as_str()), (Exit(1), ""));
        assert_eq!(err, "Error: the agent runs no client node\n");
        let empty = r#"{"stats":{"client":{"node_id":""}}}"#;
        let (code, _, err) = node(&["-self"], vec![empty, NODE_STUB, NODE, "[]"]);
        assert_eq!(
            (code, err.as_str()),
            (Exit(1), "Error: the agent runs no client node\n")
        );
        let (code, _, err) = node(&["-self"], vec!["HTTP/1.1 500 x\r\ndown"]);
        assert_eq!(code, Exit(1));
        assert!(
            err.starts_with("Error: the agent runs no client node: Unexpected response code: 500"),
            "{err}"
        );
    }

    const NODE_LIST: &str = r#"[{"ID":"aaaaaaaa-1","NodePool":"default","Datacenter":"dc1","Name":"one","NodeClass":"","Drain":false,"SchedulingEligibility":"eligible","Status":"ready","Attributes":{"os.name":"ubuntu"}},{"ID":"bbbbbbbb-2","NodePool":"default","Datacenter":"dc1","Name":"two","NodeClass":"c","Drain":true,"SchedulingEligibility":"ineligible","Status":"down"}]"#;

    // req: CLI-003 (node status -allocs, -os and -quiet: the added columns
    // and the bare IDs; cli-phase1-flags/node-status-allocs, node-status-os,
    // node-status-quiet; running allocations alone count, Q24)
    #[test]
    fn node_list_flags() {
        let allocs = r#"[{"ClientStatus":"running"},{"ClientStatus":"pending"},{"ClientStatus":"complete"}]"#;
        let (code, out, err) = node(&["-allocs"], vec![NODE_LIST, allocs, "[]", "{}"]);
        assert_eq!(code, Exit(0), "{err}");
        assert_eq!(
            out,
            "ID        Node Pool  DC   Name  Class   Drain  Eligibility  Status  Running Allocs\n\
             aaaaaaaa  default    dc1  one   <none>  false  eligible     ready   1\n\
             bbbbbbbb  default    dc1  two   c       true   ineligible   down    0\n"
        );
        assert!(err.ends_with("/ui/clients\n"), "{err}");
        let (code, out, _) = node(&["-os"], vec![NODE_LIST, "{}"]);
        assert_eq!(code, Exit(0));
        assert_eq!(
            out,
            "ID        Node Pool  DC   Name  Class   OS      Drain  Eligibility  Status\n\
             aaaaaaaa  default    dc1  one   <none>  ubuntu  false  eligible     ready\n\
             bbbbbbbb  default    dc1  two   c       <none>  true   ineligible   down\n"
        );
        let (code, out, err) = node(&["-quiet"], vec![NODE_LIST, "{}"]);
        assert_eq!(
            (code, out.as_str(), err.as_str()),
            (Exit(0), "aaaaaaaa-1\nbbbbbbbb-2\n", "")
        );
        let (code, out, _) = node(&["-allocs"], vec![NODE_LIST, "HTTP/1.1 500 x\r\nno"]);
        assert_eq!((code, out.as_str()), (Exit(1), ""));
    }

    // req: CLI-003 (node status -stats: one key block per CPU, then memory
    // and disk, after the host section; none without the client's stats;
    // cli-phase1-flags/node-status-stats)
    #[test]
    fn node_status_stats() {
        let stats = r#"{"Uptime":5,"CPUTicksConsumed":12,"CPU":[{"CPU":"cpu0","User":1.25,"System":0.5,"Idle":98.25},{"CPU":"cpu1","User":0,"System":0,"Idle":100}],"Memory":{"Used":536870912,"Total":1073741824,"Available":536870912,"Free":268435456},"DiskStats":null}"#;
        let (code, out, err) = node(
            &["-stats", "0123"],
            vec![NODE_STUB, NODE, "[]", stats, "{}"],
        );
        assert_eq!(code, Exit(0), "{err}");
        assert!(
            out.ends_with(
                "(overlay)\n\nCPU Stats\nCPU    = cpu0\nUser   = 1.25%\nSystem = 0.50%\nIdle   = 98.25%\n\n\
                 CPU    = cpu1\nUser   = 0.00%\nSystem = 0.00%\nIdle   = 100.00%\n\n\
                 Memory Stats\nTotal     = 1.0 GiB\nAvailable = 512 MiB\nUsed      = 512 MiB\nFree      = 256 MiB\n\n\
                 Disk Stats\n\nAllocations\nNo allocations placed\n"
            ),
            "{out}"
        );
        let (_, out, _) = node(&["0123"], vec![NODE_STUB, NODE, "[]", stats, "{}"]);
        assert!(!out.contains("CPU Stats"), "{out}");
        let fail = "HTTP/1.1 500 x\r\nno client";
        let (_, out, _) = node(&["-stats", "0123"], vec![NODE_STUB, NODE, "[]", fail, "{}"]);
        assert!(!out.contains("CPU Stats"), "{out}");
    }

    // req: CLI-002 (node status <id>: argument count, format flags, failed
    // reads, -json and -t of the node, cli-nodes/node-status-template)
    #[test]
    fn node_status_errors_and_formats() {
        let (code, _, err) = node(&["a", "b"], vec![]);
        assert_eq!(code, Exit(1));
        assert_eq!(
            err,
            "This command takes either no arguments or one: <node>\n"
        );
        let (code, _, err) = node(&["-self", "a"], vec![]);
        assert_eq!(code, Exit(1));
        assert!(err.starts_with("This command takes"), "{err}");
        let (code, _, err) = node(&["-json", "-t", "x", "a"], vec![]);
        assert_eq!(
            (code, err.as_str()),
            (
                Exit(1),
                "Both json and template formatting are not allowed\n"
            )
        );
        let (code, _, err) = node(
            &["0123"],
            vec![NODE_STUB, "HTTP/1.1 404 x\r\nnode not found"],
        );
        assert_eq!(code, Exit(1));
        assert!(
            err.starts_with("Error querying nodes: Unexpected response code: 404"),
            "{err}"
        );
        let (code, _, err) = node(&["0123"], vec![NODE_STUB, NODE, "HTTP/1.1 500 x\r\nx"]);
        assert_eq!(code, Exit(1));
        assert!(
            err.starts_with("Error querying nodes: Unexpected response code: 500"),
            "{err}"
        );
        let (code, out, err) = node(&["-t", "{{.Name}}", "0123"], vec![NODE_STUB, NODE]);
        assert_eq!((code, out.as_str(), err.as_str()), (Exit(0), "n1\n", ""));
        let (code, _, err) = node(&["-t", "{{", "0123"], vec![NODE_STUB, NODE]);
        assert_eq!(code, Exit(1));
        assert!(err.starts_with("Error formatting the data:"), "{err}");
        let (code, _, err) = node(&["0000"], vec!["[]"]);
        assert_eq!(
            (code, err.as_str()),
            (Exit(1), "No node(s) with prefix \"0000\" found\n")
        );
        let (code, _, err) = node(&["-ca-cert=/nonexistent", "a"], vec![]);
        assert_eq!(code, Exit(1));
        assert!(err.starts_with("Error initializing client:"), "{err}");
    }

    // req: CLI-001 (a stub without a Namespace sends no empty namespace=;
    // the configured -namespace applies to the reads after the lookup)
    #[test]
    fn stub_without_namespace_keeps_the_flag() {
        for (flags, want) in [
            (&[][..], "/v1/job/web\": "),
            (&["-namespace=ops"], "/v1/job/web?namespace=ops\": "),
        ] {
            let args: Vec<&str> = ["job", "allocs"]
                .into_iter()
                .chain(flags.iter().copied())
                .chain(["web"])
                .collect();
            let (code, _, err) = quiet(&args, r#"[{"ID":"web"}]"#);
            assert_eq!(code, Exit(1));
            assert!(err.contains(want), "{err}");
        }
    }

    // req: CLI-002 (the job, allocation and evaluation reads: argument
    // counts, both format flags, failed reads and missing versions)
    #[test]
    fn read_command_errors() {
        for (args, want) in [
            (&["job", "inspect"][..], ERR_JOB_ARG.to_owned()),
            (&["job", "history", "a", "b"], ERR_JOB_ARG.to_owned()),
            (&["alloc", "status"], format!("{ERR_ONE_ARG} <alloc>")),
            (
                &["eval", "status", "a", "b"],
                format!("{ERR_ONE_ARG} <eval>"),
            ),
            (
                &["alloc", "status", "-json", "-t", "x", "ab"],
                output::ERR_BOTH_FORMATS.to_owned(),
            ),
            (
                &["eval", "status", "-json", "-t", "x", "ab"],
                output::ERR_BOTH_FORMATS.to_owned(),
            ),
            (
                &["job", "status", "-json", "-t", "x"],
                output::ERR_BOTH_FORMATS.to_owned(),
            ),
        ] {
            assert_eq!(
                ronin_env(args, &|_| None),
                (Exit(1), String::new(), format!("{want}\n"))
            );
        }
        let ca = "-ca-cert=/nonexistent";
        for args in [
            &["alloc", "status", ca, "ab"][..],
            &["eval", "status", ca, "ab"],
            &["job", "status", ca, "-json"],
        ] {
            let (code, _, err) = ronin_env(args, &|_| None);
            assert_eq!(code, Exit(1));
            assert!(err.starts_with("Error initializing client:"), "{err}");
        }
    }

    // req: CLI-002 (a failed read after the lookup names what it read; no
    // match; a missing version; template errors)
    #[test]
    fn read_failures() {
        for (args, bodies, want) in [
            (
                &["job", "inspect", "web"][..],
                vec![WEB],
                "Error querying job: Get \"",
            ),
            (
                &["job", "history", "web"],
                vec![WEB],
                "Error querying job: Get \"",
            ),
            (
                &["alloc", "status", "0123"],
                vec![ALLOC_STUB],
                "Error querying allocation: Get \"",
            ),
            (
                &["eval", "status", "e1"],
                vec![r#"[{"ID":"e1"}]"#],
                "Error querying evaluation: Get \"",
            ),
            (
                &["eval", "status", "e1"],
                vec![r#"[{"ID":"e1"}]"#, "{}"],
                "Error querying evaluation: Get \"",
            ),
            (
                &["job", "status", "-json"],
                vec![WEB],
                "Error querying job: Get \"",
            ),
            (
                &["job", "status", "-json"],
                vec![],
                "Error querying jobs: Get \"",
            ),
            (
                &["alloc", "status", "0123"],
                vec!["[]"],
                "No allocation(s) with prefix or id \"0123\" found",
            ),
            (
                &["eval", "status", "0123"],
                vec!["[]"],
                "No evaluation(s) with prefix or id \"0123\" found",
            ),
            (
                &["job", "inspect", "web"],
                vec!["[]"],
                "No job(s) with prefix or ID \"web\" found",
            ),
            (
                &["job", "history", "web"],
                vec!["[]"],
                "No job(s) with prefix or ID \"web\" found",
            ),
            (
                &["job", "inspect", "-version", "5", "web"],
                vec![WEB, r#"{"Versions":[{"Version":0}]}"#],
                "Error: no version of the job is numbered 5",
            ),
            (
                &["alloc", "status", "-t", "{{", "0123"],
                vec![ALLOC_STUB, ALLOC],
                "Error formatting the data:",
            ),
            (
                &["eval", "status", "-t", "{{", "e1"],
                vec![r#"[{"ID":"e1"}]"#, "{}"],
                "Error formatting the data:",
            ),
            (
                &["job", "inspect", "-t", "{{.Nope}}", "web"],
                vec![WEB, "{}"],
                "Error formatting the data: template: :1:2: executing \"\" at <.Nope>: can't evaluate field Nope in type *api.Job",
            ),
        ] {
            let (code, out, err) = quiet_all(args, bodies);
            assert_eq!((code, out.as_str()), (Exit(1), ""), "{args:?}: {err}");
            assert!(err.starts_with(want), "{args:?}: {err}");
        }
    }

    // req: CLI-003 (job history -p with -full; the diff markers; a job
    // without versions; job status -json over every job)
    #[test]
    fn history_and_aggregate_shapes() {
        let versions = r#"{"Versions":[{"Version":1,"Stable":false,"SubmitTime":0,"ID":"web"},{"Version":0}],"Diffs":[{"Type":"Edited","ID":"web","Fields":[{"Type":"Added","Name":"a","Old":"","New":"1"}],"TaskGroups":[{"Type":"Deleted","Name":"g","Fields":[{"Type":"Deleted","Name":"b","Old":"2","New":""}],"Tasks":[{"Type":"Edited","Name":"t","Fields":[{"Type":"None","Name":"c","Old":"3","New":"3"}]}]}]}]}"#;
        let (code, out, _) = quiet_all(
            &["job", "history", "-p", "-full", "web"],
            vec![WEB, versions],
        );
        assert_eq!(code, Exit(0));
        let want = "Version     = 1\nStable      = false\nSubmit Date = 1970-01-01T00:00:00Z\nDiff        = \nFull        = JSON Job:\n+/- Job: \"web\"\n+   a: \"\" => \"1\"\n-   Task Group: \"g\"\n  -   b: \"2\" => \"\"\n  +/- Task: \"t\"\n        c: \"3\" => \"3\"\n{\n";
        assert!(out.starts_with(want), "{out}");
        assert!(out.ends_with("}\n\nVersion     = 0\nStable      = \nSubmit Date = \nFull        = JSON Job:\n{\n    \"Migrate\": null,\n    \"Reschedule\": null,\n    \"Version\": 0\n}\n"), "{out}");
        assert_eq!(
            quiet_all(&["job", "history", "web"], vec![WEB, "{}"]),
            (Exit(0), String::new(), String::new())
        );
        assert_eq!(
            quiet_all(&["job", "history", "-json", "web"], vec![WEB, "{}"]),
            (Exit(0), "null\n".to_owned(), String::new())
        );
        // Every job of the list, in its order, each read in its namespace.
        let jobs = r#"[{"ID":"y","Namespace":"ns"},{"ID":"x"}]"#;
        let reads = vec![
            jobs,
            r#"{"JobID":"y"}"#,
            "[]",
            "null",
            "[]",
            r#"{"JobID":"x"}"#,
            "[]",
            "null",
            "[]",
        ];
        let (code, out, _) = quiet_all(
            &[
                "job",
                "status",
                "-t",
                "{{range .}}{{.Summary.JobID}}{{end}}",
            ],
            reads,
        );
        assert_eq!((code, out.as_str()), (Exit(0), "yx\n"));
    }

    // req: CLI-003 (alloc status -short, -verbose and the deployment health;
    // eval status with failures and no blocked evaluation)
    #[test]
    fn alloc_and_eval_shapes() {
        let alloc = r#"{"ID":"0123456789abcdef","Name":"n","CreateTime":0,"ModifyTime":0,"DeploymentID":"d","DeploymentStatus":{"Healthy":true},"AllocatedResources":{"TaskLifecycles":{"s":{"Hook":"prestart"},"t":null}},"TaskStates":{"s":{"State":"dead","Events":[]},"t":{"State":"running","Events":[{"Type":"Started","Time":0}]}}}"#;
        let addr = serve(vec![ALLOC_STUB, alloc]);
        let env = |k: &str| match k {
            "NOMAD_ADDR" => Some(addr.clone()),
            "TZ" => Some(String::new()),
            _ => None,
        };
        let (code, out, _) = ronin_env(&["alloc", "status", "-short", "-verbose", "0123"], &env);
        assert_eq!(code, Exit(0));
        assert_eq!(
            out,
            "ID       = 0123456789abcdef\nName     = n\nCreated  = 1970-01-01T00:00:00Z\nModified = 1970-01-01T00:00:00Z\n\nTasks\nName  State    Last Event  Time                  Lifecycle\ns     dead                                       prestart\nt     running  Started     1970-01-01T00:00:00Z  main\n"
        );
        let stats = r#"{"Tasks":{"t":{"ResourceUsage":{"CpuStats":{"TotalTicks":12.6},"MemoryStats":{"RSS":1468006}}}}}"#;
        let (code, out, _) = quiet_all(
            &["alloc", "status", "-verbose", "0123"],
            vec![ALLOC_STUB, alloc, "null", stats],
        );
        assert_eq!(code, Exit(0));
        assert!(
            out.contains("Deployment Health   = healthy\nEvaluated Nodes     = \n"),
            "{out}"
        );
        assert!(out.contains("Allocation Time     = 0s\n"), "{out}");
        assert!(out.contains("13/0 MHz  1.4 MiB/0 B  0 B   \n"), "{out}");
        assert!(!out.contains("Placement Metrics"), "{out}");
        let alloc = r#"{"ID":"0123456789abcdef","DeploymentID":"d"}"#;
        let (_, out, _) = quiet_all(
            &["alloc", "status", "0123"],
            vec![ALLOC_STUB, alloc, "null", "{}"],
        );
        assert!(out.contains("Deployment Health   = unset\n"), "{out}");

        let eval = r#"{"ID":"e1","Status":"complete","StatusDescription":"done","FailedTGAllocs":{"g":{"CoalescedFailures":1,"NodesExhausted":0}}}"#;
        let (code, out, _) = quiet_all(
            &["eval", "status", "e1"],
            vec![r#"[{"ID":"e1"}]"#, eval, "[]"],
        );
        assert_eq!(code, Exit(0));
        assert!(out.contains("Status Description = done\n"), "{out}");
        assert!(
            out.ends_with(
                "\nFailed Placements\nTask Group \"g\" (failed to place 2 allocations):\n"
            ),
            "{out}"
        );
    }

    // req: CLI-003 (the recorded alloc, eval and job reads print their
    // recorded sections; the full replay with normalisation is compat-cli)
    #[test]
    fn recorded_reads_print_their_sections() {
        for (scenario, step) in [
            ("cli-alloc-eval", "alloc-status"),
            ("cli-alloc-eval", "alloc-status-verbose"),
            ("cli-alloc-eval", "alloc-status-short"),
            ("cli-alloc-eval", "alloc-status-stopped"),
            ("cli-alloc-eval", "eval-status"),
            ("cli-alloc-eval", "eval-status-verbose"),
            ("cli-alloc-eval", "eval-status-blocked"),
            ("cli-job-reads", "job-history-p"),
            ("cli-job-reads", "job-inspect-version"),
            ("cli-job-reads", "job-status-all-json"),
        ] {
            let step = output::recorded::step(scenario, step);
            let bodies = step["exchanges"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| {
                    // Masked times (`fixtures/README.md`) print as 2000-01-01T00:00:00Z.
                    let body = e["body"]
                        .as_str()
                        .unwrap()
                        .replace("1000000000000000000", "946684800000000000");
                    &*Box::leak(format!("HTTP/1.1 {} x\r\n{body}", e["status"]).into_boxed_str())
                })
                .collect();
            let args: Vec<&str> = step["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|a| a.as_str().unwrap())
                .collect();
            let addr = serve(bodies);
            let env = |k: &str| match k {
                "NOMAD_ADDR" => Some(addr.clone()),
                "TZ" => Some(String::new()),
                _ => None,
            };
            let (code, out, _) = ronin_env(&args, &env);
            assert_eq!(
                code,
                Exit(u8::try_from(step["exit"].as_u64().unwrap()).unwrap()),
                "{args:?}"
            );
            // Lines the recording's normalisation leaves alone.
            for line in step["stdout"].as_str().unwrap().lines() {
                if !line.contains('<') && !line.contains("  ") {
                    assert!(out.contains(line), "{args:?}: {line:?} in\n{out}");
                }
            }
        }
    }

    /// A recorded job file's path.
    fn job_file(name: &str) -> String {
        format!(
            "{}/../../fixtures/cli/jobs/{name}",
            env!("CARGO_MANIFEST_DIR")
        )
    }

    // req: CLI-003 (the plan's diff tree beyond the recorded kinds: a deleted
    // group, an edited task with its fields, several annotations, failed
    // placements; provisional, Q17)
    #[test]
    fn plan_tree_shapes() {
        let answer = r#"{"JobModifyIndex":7,"FailedTGAllocs":{"g":{}},"Diff":{"Type":"Edited","ID":"web","Fields":[{"Type":"None","Name":"x"}],"TaskGroups":[{"Type":"Deleted","Name":"old"},{"Type":"Edited","Name":"g","Updates":{"destroy":1},"Tasks":[{"Type":"Edited","Name":"t","Annotations":["a","b"],"Fields":[{"Type":"Added","Name":"Env[x]","Old":"","New":"1"}],"Objects":[{"Type":"Added","Name":"Env","Fields":[{"Type":"Deleted","Name":"y","Old":"2"}],"Objects":[{"Type":"None","Name":"Inner"}]}]},{"Type":"None","Name":"u"}]}]}}"#;
        let web = job_file("web.json");
        let (code, out, err) = quiet_all(&["job", "plan", "-json", &web], vec![answer]);
        assert_eq!((code, err.as_str()), (Exit(1), ""));
        let want = format!(
            "+/- Job: \"web\"\n    x: \"\"\n-   Task Group: \"old\"\n\n+/- Task Group: \"g\" (1 destroy)\n  +/- Task: \"t\" (a, b)\n    +   Env[x]: \"1\"\n    +   Env {{\n      -   y: \"2\"\n          Inner {{\n          }}\n        }}\n      Task: \"u\"\n\n{DRY_RUN}\n{FAILED_PLACEMENTS}\n  Task Group \"g\" (failed to place 1 allocation):\n\nJob Modify Index: 7\n"
        );
        assert!(out.starts_with(&want), "{out}");
        assert!(out.ends_with(&format!("-check-index 7 {web}\n\n{CHECK_INDEX_ADVICE}\n")));
        // No diff in the answer: no changes.
        let (code, out, _) = quiet_all(&["job", "plan", "-json", "-diff=false", &web], vec!["{}"]);
        assert_eq!(code, Exit(0));
        assert!(
            out.starts_with(&format!("{DRY_RUN}\n{ALL_PLACED}\n")),
            "{out}"
        );
    }

    // req: CLI-002 (failed writes and answers that are no JSON name the
    // command; unusable TLS files fail before a request; provisional, Q17)
    #[test]
    fn job_write_errors() {
        let web = job_file("web.json");
        for (cmd, want) in [
            ("plan", ERR_PLANNING),
            ("validate", ERR_VALIDATING),
            ("run", ERR_REGISTERING),
        ] {
            let args = ["job", cmd, "-json", &web];
            // job plan errors exit 255 (public `job plan` command page).
            let fail = if cmd == "plan" { 255 } else { 1 };
            let (code, _, err) =
                ronin_env(&args, &|k| (k == "NOMAD_ADDR").then(|| "nope://x".into()));
            assert_eq!(code, Exit(fail));
            assert!(
                err.starts_with(&format!("{want} Put \"nope://x/v1/")),
                "{err}"
            );
            assert!(
                err.ends_with("unsupported protocol scheme \"nope\"\n"),
                "{err}"
            );
            let (code, _, err) = quiet_all(&args, vec!["x"]);
            assert_eq!(
                (code, err),
                (
                    Exit(fail),
                    format!("{want} expected value at line 1 column 1\n")
                )
            );
            let (code, _, err) = ronin_env(
                &["job", cmd, "-json", "-ca-cert=/nonexistent", &web],
                &|_| None,
            );
            assert_eq!(code, Exit(fail));
            assert!(err.starts_with(ERR_CLIENT), "{err}");
        }
    }

    // req: CLI-004 (job run: an answer without an evaluation, the hint's
    // namespace from the file or -namespace, no hint when hints are off;
    // provisional, Q17)
    #[test]
    fn job_run_answers_and_hints() {
        let web = job_file("web.json");
        let (code, out, err) = quiet_all(&["job", "run", "-json", &web], vec!["{}"]);
        assert_eq!(
            (code, out.as_str(), err.as_str()),
            (Exit(0), "Job registration successful\n", "")
        );
        let (code, out, err) = ronin(
            &["job", "run", "-json", "-detach", "-namespace=ops", &web],
            vec![r#"{"EvalID":"e1"}"#, "{}"],
        );
        assert_eq!(
            (code, out.as_str()),
            (Exit(0), "Job registration successful\nEvaluation ID: e1\n")
        );
        assert!(err.ends_with("/ui/jobs/web@ops\n"), "{err}");
        let dir = std::env::temp_dir().join(format!("ronin-cli-ns-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("ns.json");
        std::fs::write(&file, r#"{"ID":"x","Namespace":"ns1"}"#).unwrap();
        let (_, _, err) = ronin(
            &[
                "run",
                "-json",
                "-detach",
                "-namespace=ops",
                file.to_str().unwrap(),
            ],
            vec![r#"{"EvalID":"e1"}"#, "{}"],
        );
        assert!(err.ends_with("/ui/jobs/x@ns1\n"), "{err}");
        // With hints on, the hint after the monitor ends with a blank line.
        let eval = r#"{"ID":"e1","Status":"complete","JobID":"web"}"#;
        let (code, out, err) = ronin(
            &["job", "run", "-json", &web],
            vec![r#"{"EvalID":"e1"}"#, "{}", eval, "[]"],
        );
        assert_eq!(code, Exit(0));
        assert!(
            out.ends_with("finished with status \"complete\"\n"),
            "{out}"
        );
        assert!(err.ends_with("/ui/jobs/web@default\n\n"), "{err}");
        // -check-index: the refusal's text and Job not updated.
        let (code, _, err) = quiet_all(
            &["job", "run", "-json", "-check-index=5", &web],
            vec!["HTTP/1.1 500 x\r\nindex differs\n"],
        );
        assert_eq!(
            (code, err.as_str()),
            (Exit(1), "index differs\nJob not updated\n")
        );
        // A refused write without -check-index is a plain error.
        let (code, _, err) = quiet_all(
            &["job", "run", "-json", &web],
            vec!["HTTP/1.1 500 x\r\nnope"],
        );
        assert_eq!(
            (code, err),
            (
                Exit(1),
                format!("{ERR_REGISTERING} Unexpected response code: 500 (nope)\n")
            )
        );
    }

    // req: CLI-002 (an invalid job prints the agent's Error text with its
    // newlines, exit 1, cli-job-writes/validate-invalid)
    #[test]
    fn validate_prints_the_agent_error() {
        let web = job_file("web.json");
        let (code, out, err) = quiet_all(
            &["job", "validate", "-json", &web],
            vec![r#"{"Error":"bad\n"}"#],
        );
        assert_eq!(
            (code, out.as_str(), err.as_str()),
            (Exit(1), "", "Job validation errors:\nbad\n\n")
        );
    }

    // req: CLI-002 (stdout that cannot be written ends the write commands
    // with exit 1)
    #[test]
    fn job_write_output_errors() {
        let web = job_file("web.json");
        let env_for = |addr: String| move |k: &str| (k == "NOMAD_ADDR").then(|| addr.clone());
        let json = Some(true);
        let mut err = Vec::new();
        let env = env_for(serve(vec![r#"{"Error":""}"#]));
        let a = JobValidateArgs {
            json,
            args: vec![web.clone()],
            ..Default::default()
        };
        assert_eq!(job_validate(&a, &env, &mut Broken, &mut err), 1);
        let env = env_for(serve(vec!["{}"]));
        let a = JobPlanArgs {
            json,
            args: vec![web.clone()],
            ..Default::default()
        };
        assert_eq!(job_plan(&a, &env, &mut Broken, &mut err), 255);
        let env = env_for(serve(vec!["{}"]));
        let a = JobRunArgs {
            json,
            args: vec![web],
            ..Default::default()
        };
        let env = move |k: &str| {
            if k == "NOMAD_CLI_SHOW_HINTS" {
                Some("0".into())
            } else {
                env(k)
            }
        };
        assert_eq!(job_run(&a, &env, &mut Broken, &mut err), 1);
        assert_eq!(String::from_utf8(err).unwrap(), "closed\nclosed\nclosed\n");
    }

    // req: CLI-002 (the job writes' argument counts, numbers, lookups and
    // failed requests; provisional texts, Q19)
    #[test]
    fn job_action_errors() {
        let refused = "HTTP/1.1 500 x\r\nnope";
        for (args, want) in [
            (&["stop"][..], ERR_JOB_ARG.to_owned()),
            (&["job", "eval", "a", "b"], ERR_JOB_ARG.to_owned()),
            (&["job", "dispatch"], ERR_DISPATCH_ARGS.to_owned()),
            (
                &["job", "dispatch", "a", "b", "c"],
                ERR_DISPATCH_ARGS.to_owned(),
            ),
            (&["job", "periodic", "force"], ERR_JOB_ARG.to_owned()),
            (&["job", "scale", "web"], ERR_SCALE_ARGS.to_owned()),
            (&["job", "revert", "web"], ERR_REVERT_ARGS.to_owned()),
            (
                &["job", "scale", "web", "g", "x"],
                format!("{ERR_NUMBER} \"x\""),
            ),
            (
                &["job", "revert", "web", "-1"],
                format!("{ERR_NUMBER} \"-1\""),
            ),
        ] {
            assert_eq!(
                ronin_env(args, &|_| None),
                (Exit(1), String::new(), format!("{want}\n")),
                "{args:?}"
            );
        }
        for args in [
            &["job", "stop", "web"][..],
            &["job", "eval", "web"],
            &["job", "scale", "web", "g", "2"],
            &["job", "revert", "web", "0"],
            &["job", "dispatch", "web"],
            &["job", "periodic", "force", "web"],
        ] {
            assert_eq!(
                quiet(args, "[]"),
                (
                    Exit(1),
                    String::new(),
                    "No job(s) with prefix or ID \"web\" found\n".to_owned()
                ),
                "{args:?}"
            );
        }
        for (args, bodies, want) in [
            (&["job", "stop", "web"][..], vec![WEB], ERR_QUERYING_JOB),
            (
                &["job", "stop", "web"],
                vec![WEB, "{}", refused],
                ERR_STOPPING,
            ),
            (&["job", "eval", "web"], vec![WEB, refused], ERR_EVALUATING),
            (
                &["job", "scale", "web", "g", "2"],
                vec![WEB],
                ERR_QUERYING_JOB,
            ),
            (
                &["job", "scale", "web", "g", "2"],
                vec![WEB, "{}", refused],
                ERR_SCALING,
            ),
            (
                &["job", "scale", "web", "g", "2"],
                vec![WEB, "{}", "{}"],
                ERR_QUERYING_JOB,
            ),
            (
                &["job", "revert", "web", "0"],
                vec![WEB, refused],
                ERR_REVERTING,
            ),
            (
                &["job", "dispatch", "web"],
                vec![WEB, refused],
                ERR_DISPATCHING,
            ),
            (
                &["job", "periodic", "force", "web"],
                vec![WEB, refused],
                ERR_FORCING,
            ),
        ] {
            let (code, out, err) = quiet_all(args, bodies);
            assert_eq!((code, out.as_str()), (Exit(1), ""), "{args:?}: {err}");
            assert!(err.starts_with(&format!("{want} ")), "{args:?}: {err}");
        }
    }

    // req: CLI-004 (an answer without an evaluation ends the write with
    // exit 0 and no monitor; eval -detach -verbose prints the full ID;
    // provisional, Q19)
    #[test]
    fn job_actions_without_an_evaluation() {
        for args in [
            &["job", "stop", "web"][..],
            &["job", "eval", "web"],
            &["job", "scale", "web", "g", "2"],
            &["job", "revert", "web", "0"],
            &["job", "periodic", "force", "web"],
        ] {
            let (code, out, err) = quiet_all(args, vec![WEB, "{}", "{}", "{}"]);
            assert_eq!(
                (code, out.as_str(), err.as_str()),
                (Exit(0), "", ""),
                "{args:?}"
            );
        }
        let (code, out, _) = quiet_all(
            &["job", "eval", "-detach", "-verbose", "web"],
            vec![WEB, r#"{"EvalID":"0123456789"}"#],
        );
        assert_eq!(
            (code, out.as_str()),
            (Exit(0), "Created eval ID: \"0123456789\" \n")
        );
    }

    // req: CLI-004 (a job write follows its evaluation with the monitor;
    // job stop -detach prints the full evaluation ID, cli-job-writes/stop,
    // stop-detach)
    #[test]
    fn job_actions_follow_or_detach() {
        let eval = r#"{"ID":"e1","Status":"complete","JobID":"cron"}"#;
        let (code, out, _) = quiet_all(
            &["job", "periodic", "force", "web"],
            vec![WEB, r#"{"EvalID":"e1"}"#, eval, "[]"],
        );
        assert_eq!(code, Exit(0));
        assert!(
            out.ends_with("Evaluation \"e1\" finished with status \"complete\"\n"),
            "{out}"
        );
        let (code, out, _) = quiet_all(
            &["stop", "-detach", "web"],
            vec![WEB, "{}", r#"{"EvalID":"0123456789"}"#],
        );
        assert_eq!((code, out.as_str()), (Exit(0), "0123456789\n"));
    }

    // req: CLI-003 (job dispatch prints the child job and evaluation, then
    // the hint naming the child with its `/` escaped, cli-job-writes/dispatch;
    // no hint without an agent; stdout that cannot be written)
    #[test]
    fn dispatch_output_and_hint() {
        let answer = r#"{"DispatchedJobID":"p/c","EvalID":""}"#;
        let (code, out, err) = ronin(&["job", "dispatch", "web"], vec![WEB, answer, "{}"]);
        assert_eq!(
            (code, out.as_str()),
            (Exit(0), "Dispatched Job ID = p/c\nEvaluation ID     = \n\n")
        );
        assert!(err.ends_with("/ui/jobs/p%2Fc@default\n\n"), "{err}");
        let (code, _, err) = ronin(&["job", "dispatch", "web"], vec![WEB, answer]);
        assert_eq!((code, err.as_str()), (Exit(0), ""));
        let addr = serve(vec![WEB, answer]);
        let env = |k: &str| match k {
            "NOMAD_ADDR" => Some(addr.clone()),
            "NOMAD_CLI_SHOW_HINTS" => Some("0".into()),
            _ => None,
        };
        let a = JobDispatchArgs {
            follow: JobFollowArgs {
                args: vec!["web".into()],
                ..Default::default()
            },
            ..Default::default()
        };
        let mut err = Vec::new();
        assert_eq!(job_dispatch(&a, &env, &mut Broken, &mut err), 1);
        assert_eq!(err, b"closed\n");
    }

    // req: CLI-002 (`job periodic` takes `force`; anything else prints the
    // group's usage with exit 1)
    #[test]
    fn periodic_needs_force() {
        for args in [&["job", "periodic"][..], &["job", "periodic", "nope"]] {
            let (code, out, err) = ronin_env(args, &|_| None);
            assert_eq!((code, err.as_str()), (Exit(1), ""), "{args:?}");
            assert!(out.contains("    periodic force "), "{out}");
        }
    }

    // req: CLI-002 (the C6 job flags' unrecorded edges: a scale without a
    // group on a job with several, an unreadable payload, a -meta without
    // `=`, a version -version does not name, -json with -t, and -detach on
    // a closed stdout; provisional, Q19)
    #[test]
    fn phase1_flag_edges() {
        let groups = r#"{"TaskGroups":{"a":{},"b":{}}}"#;
        assert_eq!(
            quiet_all(&["job", "scale", "web", "2"], vec![WEB, groups]),
            (Exit(1), String::new(), format!("{ERR_SCALE_GROUP}\n"))
        );
        let (code, _, err) = ronin_env(&["job", "dispatch", "web", "/nonexistent"], &|_| None);
        assert_eq!(code, Exit(1));
        assert!(err.starts_with(&format!("{ERR_PAYLOAD} ")), "{err}");
        let answer = r#"{"DispatchedJobID":"p/c","EvalID":"e1"}"#;
        let (code, out, _) = quiet_all(
            &[
                "job", "dispatch", "-detach", "-meta", "k", "-meta", "a=b=c", "web",
            ],
            vec![WEB, answer],
        );
        assert_eq!(
            (code, out.as_str()),
            (Exit(0), "Dispatched Job ID = p/c\nEvaluation ID     = e1\n")
        );
        let versions = r#"{"Versions":[{"Version":1},{"Version":0}]}"#;
        assert_eq!(
            quiet_all(
                &["job", "history", "-version", "3", "web"],
                vec![WEB, versions]
            ),
            (
                Exit(1),
                String::new(),
                "Error: no version of the job is numbered 3\n".to_owned()
            )
        );
        let (code, out, _) = quiet_all(
            &["job", "history", "-version", "0", "web"],
            vec![WEB, versions],
        );
        assert_eq!(
            (code, out.as_str()),
            (Exit(0), "Version     = 0\nStable      = \nSubmit Date = \n")
        );
        assert_eq!(
            ronin_env(&["job", "history", "-json", "-t", "x", "web"], &|_| None),
            (
                Exit(1),
                String::new(),
                format!("{}\n", output::ERR_BOTH_FORMATS)
            )
        );
        let (code, _, err) = quiet_all(
            &["job", "history", "-t", "{{.x", "web"],
            vec![WEB, versions],
        );
        assert_eq!(code, Exit(1));
        assert!(err.starts_with("Error formatting the data:"), "{err}");
        for (args, bodies) in [
            (
                &["job", "revert", "-detach", "web", "0"][..],
                vec![WEB, "{}"],
            ),
            (
                &["job", "scale", "-detach", "web", "g", "1"],
                vec![WEB, "{}", "{}", "{}"],
            ),
        ] {
            let addr = serve(bodies);
            let env = |k: &str| (k == "NOMAD_ADDR").then(|| addr.clone());
            let mut err = Vec::new();
            let words = std::iter::once("ronin").chain(args.iter().copied());
            let code = crate::run(words, &env, &mut std::io::empty(), &mut Broken, &mut err);
            assert_eq!(
                (code, err.as_slice()),
                (Exit(1), &b"closed\n"[..]),
                "{args:?}"
            );
        }
        let mut err = Vec::new();
        let a = JobRunArgs {
            json: Some(true),
            output: Some(true),
            args: vec![job_file("run.json")],
            ..Default::default()
        };
        assert_eq!(job_run(&a, &|_| None, &mut Broken, &mut err), 1);
        assert_eq!(err, b"closed\n");
        // A job file that is no object takes no namespace flags.
        let dir = std::env::temp_dir().join(format!("ronin-cli-output-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let list = dir.join("list.json");
        std::fs::write(&list, "[1]").unwrap();
        let a = JobRunArgs {
            consul_namespace: Some("x".into()),
            args: vec![list.to_str().unwrap().to_owned()],
            ..a
        };
        let mut out = Vec::new();
        assert_eq!(job_run(&a, &|_| None, &mut out, &mut Vec::new()), 0);
        assert_eq!(out, b"{\n    \"Job\": [\n        1\n    ]\n}\n");
    }

    // req: CLI-001 (the C6 job flags reach their commands: the HCL-only
    // flags refuse first (R2), -diff-version needs -p, -detach prints the
    // evaluation, a scale without a group takes the job's one group,
    // eval status -monitor follows; cli-phase1-flags)
    #[test]
    fn phase1_flags_reach_their_commands() {
        let hcl = format!("{}\n", crate::ERR_HCL);
        for args in [
            &["job", "run", "-var", "a=b", "x"][..],
            &["job", "run", "-var-file", "v", "x"],
            &["job", "run", "-hcl2-strict=false", "x"],
            &["job", "inspect", "-hcl", "web"],
            &["job", "inspect", "-with-vars", "web"],
        ] {
            assert_eq!(
                ronin_env(args, &|_| None),
                (Exit(1), String::new(), hcl.clone()),
                "{args:?}"
            );
        }
        assert_eq!(
            ronin_env(&["job", "history", "-diff-version", "0", "web"], &|_| None),
            (Exit(1), String::new(), format!("{ERR_DIFF_WITHOUT_P}\n"))
        );
        let diffs = r#"{"Versions":[{"Version":1},{"Version":0}],
            "Diffs":[{"Type":"Edited","ID":"web"},{"Type":"None","ID":"web"}]}"#;
        let (code, out, _) = quiet_all(
            &["job", "history", "-p", "-diff-version", "0", "web"],
            vec![WEB, diffs],
        );
        assert_eq!(code, Exit(0));
        assert!(
            out.ends_with("+/- Job: \"web\"\n\nVersion     = 0\nStable      = \nSubmit Date = \n"),
            "{out}"
        );
        let eval = r#"{"EvalID":"e1"}"#;
        for (args, bodies, want) in [
            (
                &["job", "periodic", "force", "-detach", "web"][..],
                vec![WEB, eval],
                format!("{FORCED}\nEvaluation ID: e1\n"),
            ),
            (
                &["job", "revert", "-detach", "web", "0"],
                vec![WEB, eval],
                "Evaluation ID: e1\n".to_owned(),
            ),
            (
                &["job", "scale", "-detach", "web", "2"],
                vec![WEB, r#"{"TaskGroups":{"g":{}}}"#, eval, "{}"],
                format!("{SCALED}\nEvaluation ID: e1\n"),
            ),
        ] {
            assert_eq!(
                quiet_all(args, bodies),
                (Exit(0), want, String::new()),
                "{args:?}"
            );
        }
        let (code, out, _) = ronin_env(
            &[
                "job",
                "run",
                "-json",
                "-output",
                "-consul-namespace",
                "c",
                "-vault-namespace",
                "v",
                &job_file("run.json"),
            ],
            &|_| None,
        );
        assert_eq!(code, Exit(0));
        assert!(
            out.contains("\"ConsulNamespace\": \"c\",\n        \"VaultNamespace\": \"v\""),
            "{out}"
        );
        let lookup = r#"[{"ID":"e1"}]"#;
        let done = r#"{"ID":"e1","Status":"complete","JobID":"j"}"#;
        let (code, out, _) = quiet_all(
            &["eval", "status", "-monitor", "e1"],
            vec![lookup, done, "[]"],
        );
        assert_eq!(code, Exit(0));
        assert!(out.contains("Monitoring evaluation \"e1\""), "{out}");
    }

    /// A stdout whose writes fail.
    pub(crate) struct Broken;

    impl Write for Broken {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("closed"))
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
}
