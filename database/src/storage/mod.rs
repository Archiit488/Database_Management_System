pub mod buffer_pool;
pub mod disk_comms; // Add this line

// Optional: make them easier to use elsewhere
pub use buffer_pool::BufferPoolManager;
pub use disk_comms::DiskChannel;