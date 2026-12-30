//! Embeds the Windows application icon (resource ID 1) into `udp-punch.exe`.
//! GPUI's Windows platform loads `LoadImageW(GetModuleHandleW(None), MAKEINTRESOURCE(1), IMAGE_ICON, ...)`
//! for the window class icon, so embedding it simultaneously sets the Explorer,
//! taskbar, and window titlebar icons.

fn main() {
    println!("cargo:rerun-if-changed=icon.rc");
    println!("cargo:rerun-if-changed=../../assets/icon.ico");
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
        embed_resource::compile("icon.rc", embed_resource::NONE)
            .manifest_optional()
            .unwrap();
    }
}
