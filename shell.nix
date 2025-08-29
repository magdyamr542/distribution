{
  pkgs ? import <nixpkgs> {
    config = { 
      allowUnfree = true; 
    }; 
  },
}:
pkgs.mkShell {
  nativeBuildInputs = with pkgs.buildPackages; [
    go
    gcc
    protobuf
    protoc-gen-go
    protoc-gen-go-grpc
    glibc
    zlib
  ];
  allowUnfree = true;
  shellHook = ''
  '';
}
