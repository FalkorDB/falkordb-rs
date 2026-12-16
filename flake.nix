{
  description = "Development shell for falkordb-rs";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.11";

  outputs = { self, nixpkgs }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" ];
      forAll = f: nixpkgs.lib.genAttrs systems (s: f nixpkgs.legacyPackages.${s});
    in
    {
      devShells = forAll (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [
            # Rust toolchain (nixpkgs stable; Cargo.toml needs >= 1.95)
            rustc
            cargo
            clippy
            rustfmt
            rust-analyzer

            # Native deps for openssl-sys / native-tls features
            pkg-config
            openssl

            # Tools used by the Justfile and CI
            just
            cargo-nextest
            cargo-deny
            cargo-rdme
            curl          # embedded-bundle build.rs downloads the module
            valkey        # server for the `embedded` feature (needs 8.0+)
            docker-client # `just db-*` recipes run FalkorDB in Docker
          ];

          # Let rust-analyzer find the standard library sources.
          RUST_SRC_PATH = "${pkgs.rustPlatform.rustLibSrc}";
        };
      });
    };
}
