// Package version holds the connector's release version.
package version

// Version is the connector's version, without the "v". The release workflows read it and tag the
// release v<Version>, so bump it in a pull request before releasing: see RELEASING.md. CI fails
// unless it is a semantic version Go accepts, such as 1.2.3 or 1.2.3-rc.1.
const Version = "0.1.0"
