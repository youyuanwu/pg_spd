fn main() {
    if std::env::var_os("CARGO_FEATURE_OCF").is_some() {
        // The bdev and RPC methods register through native constructors.
        println!("cargo:rustc-link-lib=static:+whole-archive,-bundle=spdk_bdev_ocf");
    }
}
