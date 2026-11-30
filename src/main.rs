fn main() -> std::process::ExitCode {
    match colab_rs::cli::run() {
        Ok(code) => std::process::ExitCode::from(code),
        Err(error) => {
            eprintln!("runcolab: {error:#}");
            std::process::ExitCode::FAILURE
        }
    }
}
