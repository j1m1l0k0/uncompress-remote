#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod gui_app;

use std::sync::Arc;

fn main() -> Result<(), eframe::Error> {
    let layout = gui_app::initial_layout();
    let options = eframe::NativeOptions {
        viewport: eframe::egui::ViewportBuilder::default()
            .with_inner_size(layout.inner_size)
            .with_position(layout.position)
            .with_min_inner_size(layout.inner_size)
            .with_max_inner_size(layout.inner_size)
            .with_resizable(false)
            .with_decorations(false)
            .with_title("Compressing Remote")
            .with_icon(Arc::new(gui_app::app_icon())),
        ..Default::default()
    };
    eframe::run_native(
        "Compressing Remote",
        options,
        Box::new(move |cc| Ok(Box::new(gui_app::GuiApp::new(cc, layout)))),
    )
}
