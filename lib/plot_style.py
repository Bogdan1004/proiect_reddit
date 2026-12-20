"""Stil comun pentru toate graficele (matplotlib): aceeași paletă și aceleași reguli peste tot.

Reguli urmate: o singură axă Y per grafic, culori categoriale într-o ordine fixă,
paletă secvențială cu o singură nuanță pentru mărimi, paletă divergentă (albastru <-> roșu,
cu gri la mijloc) pentru abateri de la o valoare de referință, text în nuanțe neutre.
"""
import matplotlib as mpl
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap

# Culori categoriale, mereu în această ordine (paletă verificată pentru daltonism)
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
OTHER = "#c2c2c2"                     # categoria "altele"
INK, INK2 = "#191919", "#666666"     # text principal / secundar
GRID, AXIS = "#e7e7e7", "#c2c2c2"

BLUE_RAMP = ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]
SEQUENTIAL = LinearSegmentedColormap.from_list("seq_blue", BLUE_RAMP)
# pentru puncte/marcaje discrete: fără cele mai deschise trepte, ca să rămână vizibile pe fundal alb
SEQUENTIAL_MARKS = LinearSegmentedColormap.from_list("seq_blue_marks", ["#84b9f3", "#338ced", "#1b64be", "#0e3d7e"])
# sub valoarea de referință -> roșu, peste -> albastru, la referință -> gri neutru
DIVERGING = LinearSegmentedColormap.from_list("div_red_blue", ["#c42b2c", "#f39a9a", "#efefef", "#84b9f3", "#1757ac"])
POSITIVE, NEGATIVE = "#257de0", "#ec4647"


def apply():
    mpl.rcParams.update({
        "font.family": "DejaVu Sans",
        "font.size": 10,
        "text.color": INK,
        "axes.labelcolor": INK2,
        "axes.edgecolor": AXIS,
        "axes.titlesize": 11,
        "axes.titleweight": "bold",
        "axes.titlelocation": "left",
        "axes.grid": True,
        "axes.axisbelow": True,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "grid.color": GRID,
        "grid.linewidth": 0.8,
        "xtick.color": INK2,
        "ytick.color": INK2,
        "legend.frameon": False,
        "lines.linewidth": 2,
        "figure.dpi": 110,
        "savefig.dpi": 140,
        "savefig.bbox": "tight",
        "figure.facecolor": "white",
    })


def save(fig, path):
    fig.savefig(path)
    plt.close(fig)
    print("    ->", path.replace("/opt/project/", ""))
