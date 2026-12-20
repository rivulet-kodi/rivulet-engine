// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package types

import "encoding/json"

// Wire contract of the /{ipcKey}/downloader/* API consumed by stremio-core
// 0.71 (src/types/downloads/download.rs, src/types/streaming_server/
// download_info.rs, src/models/ctx/update_downloads.rs; commits 5115f453,
// d651b1e2, d187646f, fae3999d). core deserialises these with serde, so the
// names, units and optionality below are a contract, not a convenience.

// DownloadStatus is the status string of a Download. core maps exactly
// "running", "paused" and "finished"; anything else deserialises as its Error
// variant (download.rs `#[serde(other)]`), so DownloadStatusError is only a
// conventional spelling.
type DownloadStatus string

const (
	DownloadStatusRunning  DownloadStatus = "running"
	DownloadStatusPaused   DownloadStatus = "paused"
	DownloadStatusFinished DownloadStatus = "finished"
	DownloadStatusError    DownloadStatus = "error"
)

// DownloadAssetStatus is the status of one asset: "pending", "finished" or
// "error". Any other value makes core skip the asset (VecSkipError).
type DownloadAssetStatus string

const (
	DownloadAssetPending  DownloadAssetStatus = "pending"
	DownloadAssetFinished DownloadAssetStatus = "finished"
	DownloadAssetError    DownloadAssetStatus = "error"
)

// DownloadAsset is an entry of Download.Assets. URL is the asset's source URL
// (artwork, subtitles); it is absent for content assets such as "meta".
type DownloadAsset struct {
	Key    string              `json:"key"`
	Status DownloadAssetStatus `json:"status"`
	URL    string              `json:"url,omitempty"`
	Lang   string              `json:"lang,omitempty"`
	Label  string              `json:"label,omitempty"`
	ID     string              `json:"id,omitempty"`
}

// DownloadSubtitle is core's ExternalSubtitle (download_info.rs): the legacy
// DownloadInfo view lists finished subtitles assets this way. All four fields
// are required there.
type DownloadSubtitle struct {
	ID    string `json:"id"`
	Lang  string `json:"lang"`
	URL   string `json:"url"`
	Label string `json:"label"`
}

// Download is the response of getAll/get/add. It is the union of core's
// Download (download.rs) and DownloadInfo (download_info.rs) so one body
// satisfies both deserialisers: `progress` is a percentage 0..100 (core's
// fixtures use 10/50/100), `total` is 0 while unknown (core also accepts
// null, fae3999d), `createdAt` is epoch milliseconds, `speed` is bytes/s.
// Package is core's opaque DownloadPackage, stored and echoed verbatim.
type Download struct {
	ID         string             `json:"id"`
	URL        string             `json:"url"`
	Status     DownloadStatus     `json:"status"`
	Progress   float64            `json:"progress"`
	Total      int64              `json:"total"`
	Downloaded int64              `json:"downloaded"`
	Speed      int64              `json:"speed"`
	Error      *string            `json:"error"`
	FileName   *string            `json:"fileName"`
	CreatedAt  int64              `json:"createdAt"`
	Package    json.RawMessage    `json:"package,omitempty"`
	Assets     []DownloadAsset    `json:"assets"`
	Subtitles  []DownloadSubtitle `json:"subtitles,omitempty"`
}

// AddDownloadAsset is an entry of AddDownloadRequest.Assets
// (download.rs AddDownloadAsset): either URL (fetched by the server) or
// Content (an inline JSON document, the "meta" asset), never required both.
type AddDownloadAsset struct {
	Key     string          `json:"key"`
	URL     string          `json:"url,omitempty"`
	Content json.RawMessage `json:"content,omitempty"`
	Lang    string          `json:"lang,omitempty"`
	Label   string          `json:"label,omitempty"`
	ID      string          `json:"id,omitempty"`
}

// AddDownloadRequest is the POST body of /{ipcKey}/downloader/add.
type AddDownloadRequest struct {
	URL     string             `json:"url"`
	Package json.RawMessage    `json:"package,omitempty"`
	Assets  []AddDownloadAsset `json:"assets,omitempty"`
}

// SuccessResponse is core's SuccessResponse (api/response.rs): `success` must
// be the literal true or core's deserialiser fails.
type SuccessResponse struct {
	Success bool `json:"success"`
}
