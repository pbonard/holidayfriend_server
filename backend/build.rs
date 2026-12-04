// the clients of chat's InviteService, from the copy of its proto, and of the vector service's VectorService. the
// server of PostService, which the vector service asks. needs protoc
fn main() {
    tonic_prost_build::configure()
        .build_server(false)
        .compile_protos(&["proto/invite.proto", "proto/vector.proto"], &["proto"])
        .expect("fail to compile the client protos");
    tonic_prost_build::configure()
        .build_client(false)
        .compile_protos(&["proto/post.proto"], &["proto"])
        .expect("fail to compile proto/post.proto");
}
