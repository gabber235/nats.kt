{
  description = "Tools to build and test Typewriter's fork of NATS.kt";

  # The revision Typewriter's repositories share.
  inputs.nixpkgs.url = "github:nixos/nixpkgs/1e69be93f90631933f1b6cb823bc985c152d2575";

  outputs =
    { nixpkgs, ... }:
    {
      devShells = nixpkgs.lib.genAttrs [ "x86_64-linux" "aarch64-linux" "aarch64-darwin" ] (
        system: with nixpkgs.legacyPackages.${system}; {
          default = mkShellNoCC {
            packages = [
              jdk21_headless
              nats-server
              openssl # certificates for the TLS tests
            ];
          };
        }
      );
    };
}
