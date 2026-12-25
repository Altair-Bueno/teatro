//! A word that `tasks!` does not know.
struct Node;
struct Asker;

teatro_silo::tasks!(Node { pined Asker });

fn main() {}
