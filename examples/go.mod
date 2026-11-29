module github.com/netboxlabs/netbox-turbobulk-go/examples

go 1.24.9

require (
	github.com/netboxlabs/netbox-turbobulk-go v0.0.0
	github.com/netboxlabs/netbox-turbobulk-go/parquet v0.0.0
)

require (
	github.com/andybalholm/brotli v1.3.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/klauspost/compress v1.17.9 // indirect
	github.com/parquet-go/bitpack v1.0.3 // indirect
	github.com/parquet-go/jsonlite v1.5.5 // indirect
	github.com/parquet-go/parquet-go v0.31.0 // indirect
	github.com/pierrec/lz4/v4 v4.1.33 // indirect
	github.com/twpayne/go-geom v1.6.1 // indirect
	golang.org/x/sys v0.38.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

// The examples always build against the checkout they live in. Copy an example
// into your own module and drop these lines to use a released version.
replace github.com/netboxlabs/netbox-turbobulk-go => ../

replace github.com/netboxlabs/netbox-turbobulk-go/parquet => ../parquet
