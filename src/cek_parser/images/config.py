"""Colours and layout geometry of the rendered schedule images."""

from __future__ import annotations

from dataclasses import dataclass

from ..constants import HOURS_PER_DAY

Color = tuple[int, int, int]

BACKGROUND: Color = (250, 250, 250)
TABLE_BG: Color = (255, 255, 255)
GRID_COLOR: Color = (139, 139, 139)
TEXT_COLOR: Color = (0, 0, 0)
HEADER_BG: Color = (245, 247, 250)
FOOTER_COLOR: Color = (140, 140, 140)

OUTAGE_COLOR: Color = (147, 170, 210)
POSSIBLE_COLOR: Color = (255, 220, 115)
AVAILABLE_COLOR: Color = (255, 255, 255)

OUTPUT_SCALE = 3
"""Images are drawn at 1x and upscaled (LANCZOS) before saving."""


@dataclass(frozen=True)
class Layout:
    """Geometry of a schedule table image (all values in 1x pixels)."""

    cell_w: int = 44
    cell_h: int = 36
    left_col_w: int = 140
    header_h: int = 34
    spacing: int = 60
    header_spacing: int = 35
    hour_row_h: int = 90
    legend_h: int = 60
    bottom_padding: int = 40
    legend_box: int = 18
    legend_text_pad: int = 4
    """Extra horizontal space between a legend box+text pair and the next one."""

    @property
    def table_x0(self) -> int:
        return self.spacing

    @property
    def table_y0(self) -> int:
        return self.spacing + self.header_h + self.hour_row_h + self.header_spacing

    @property
    def table_x1(self) -> int:
        return self.table_x0 + self.left_col_w + HOURS_PER_DAY * self.cell_w

    @property
    def hour_y0(self) -> int:
        return self.table_y0 - self.hour_row_h

    @property
    def width(self) -> int:
        return self.spacing * 2 + self.left_col_w + HOURS_PER_DAY * self.cell_w

    def table_y1(self, n_rows: int) -> int:
        return self.table_y0 + n_rows * self.cell_h

    def height(self, n_rows: int) -> int:
        return (
            self.spacing * 2
            + self.header_h
            + self.hour_row_h
            + n_rows * self.cell_h
            + self.legend_h
            + self.bottom_padding
        )

    def cell_x0(self, hour_index: int) -> int:
        return self.table_x0 + self.left_col_w + hour_index * self.cell_w


FULL_LAYOUT = Layout()
"""All queues for one day."""

GROUP_LAYOUT = Layout(
    left_col_w=160,
    header_spacing=45,
    hour_row_h=70,
    legend_h=80,
    bottom_padding=85,
    legend_box=20,
    legend_text_pad=6,
)
"""One queue for several days."""
