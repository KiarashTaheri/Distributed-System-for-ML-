pub mod distributed {
    tonic::include_proto!("distributed"); // must match `package` name
}

fn main() {
    println!("Distributed runtime booting");
}
