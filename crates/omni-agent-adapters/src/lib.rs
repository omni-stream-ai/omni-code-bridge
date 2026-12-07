//! Shared implementation of the `omni-agent-adapter/1` stdio contract.

pub mod claude;
pub mod opencode;
pub mod pi;
pub mod protocol;

pub use protocol::run;
