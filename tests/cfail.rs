use std::env;

#[test]
fn compile_fail() {
    if env::var_os("CI").is_some() && env::var_os("SKIP_CFAIL").is_some() {
        return;
    }
    cfail::run();
}
