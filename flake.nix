{
  description = "Development shell for falkordb-rs";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.11";

  outputs = { self, nixpkgs }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" ];
      forAll = f: nixpkgs.lib.genAttrs systems (s: f nixpkgs.legacyPackages.${s});
    in
    {
      devShells = forAll (pkgs:
        let
          # The FalkorDB Python client isn't in nixpkgs; `just db-populate`
          # (resources/populate_graph.py) needs it to load the test fixture.
          falkordb-py = pkgs.python3Packages.buildPythonPackage rec {
            pname = "falkordb";
            version = "1.8.2";
            pyproject = true;
            src = pkgs.fetchPypi {
              inherit pname version;
              hash = "sha256-JE3GHa9eNmqEVc6pFuTPWHdycxKanX3uZXxaPuThi/c=";
            };
            build-system = [ pkgs.python3Packages.hatchling ];
            dependencies = with pkgs.python3Packages; [ redis python-dateutil ];
            pythonImportsCheck = [ "falkordb" ];
          };
        in
        {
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
              (python3.withPackages (_: [ falkordb-py ]))  # `just db-populate`
            ];

            # Let rust-analyzer find the standard library sources.
            RUST_SRC_PATH = "${pkgs.rustPlatform.rustLibSrc}";
          };
        });
    };
}
