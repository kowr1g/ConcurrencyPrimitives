// swift-tools-version: 6.0
import PackageDescription

let package = Package(
    name: "ConcurrencyPrimitives",
    platforms: [.macOS(.v15), .iOS(.v18)],
    products: [
        .library(name: "ConcurrencyPrimitives", targets: ["ConcurrencyPrimitives"]),
    ],
    targets: [
        .target(name: "ConcurrencyPrimitives"),
        .testTarget(name: "ConcurrencyPrimitivesTests", dependencies: ["ConcurrencyPrimitives"]),
    ],
    swiftLanguageModes: [.v6]
)
