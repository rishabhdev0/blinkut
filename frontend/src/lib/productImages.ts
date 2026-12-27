import type { StoreProduct } from "./types";

export const BANNER_FESTIVAL_DROP = "/images/banners/festival-drop.webp";
export const BANNER_FESTIVAL_BAG = "/images/banners/festival-bag-hero.webp";
export const FALLBACK_GROCERY_IMAGE = "/images/fallbacks/grocery.webp";
export const FALLBACK_SWEETS_IMAGE = "/images/fallbacks/sweets.webp";
export const OPS_WAREHOUSE_HERO = "/images/ops/warehouse-hero.webp";
export const OPS_SIGNIN_LAPTOP = "/images/ops/signin-laptop.webp";
export const OPS_SERVER_RESTOCK = "/images/ops/server-restock.webp";

const EXPLICIT_SKU_IMAGES: Record<string, string> = {
  hot_01: "/images/products/alphonso-mango.webp",
  hot_02: "/images/products/mysore-pak.webp",
  hot_03: "/images/products/filter-coffee.webp",
  hot_04: "/images/products/sweets-box.webp",
  hot_05: "/images/products/diya-set.webp",
  hot_06: "/images/fallbacks/sweets.webp",
  hot_07: "/images/products/filter-coffee.webp",
  hot_08: "/images/products/cold-oil-bottle.webp",
  hot_09: "/images/products/pistachios.webp",
  hot_10: "/images/products/sweets-box.webp",
  hot_11: "/images/products/diya-set.webp",
  hot_12: "/images/products/filter-coffee.webp",
  hot_13: "/images/products/sweets-box.webp",
  hot_14: "/images/products/cow-ghee.webp",
  hot_15: "/images/products/diya-set.webp",
  hot_16: "/images/products/namkeen-bowl.webp",
  hot_17: "/images/products/cold-oil-bottle.webp",
  hot_18: "/images/fallbacks/sweets.webp",
  hot_19: "/images/products/sweets-box.webp",
  hot_20: "/images/products/cold-oil-bottle.webp",
  sku_01: "/images/products/milk.webp",
  sku_02: "/images/products/sourdough-bread.webp",
  sku_03: "/images/products/brown-eggs.webp",
  sku_04: "/images/products/baby-spinach.webp",
  sku_05: "/images/products/vine-tomatoes.webp",
  sku_06: "/images/products/cow-ghee.webp",
  sku_07: "/images/products/cold-oil-bottle.webp",
  sku_08: "/images/products/milk.webp",
  sku_09: "/images/products/filter-coffee.webp",
  sku_10: "/images/products/namkeen-bowl.webp",
};

const KEYWORD_IMAGES: Array<[string, string]> = [
  ["mango", "/images/products/alphonso-mango.webp"],
  ["mysore pak", "/images/products/mysore-pak.webp"],
  ["kaapi", "/images/products/filter-coffee.webp"],
  ["coffee", "/images/products/filter-coffee.webp"],
  ["chai", "/images/products/filter-coffee.webp"],
  ["oolong", "/images/products/filter-coffee.webp"],
  ["diya", "/images/products/diya-set.webp"],
  ["pooja", "/images/products/diya-set.webp"],
  ["ghee", "/images/products/cow-ghee.webp"],
  ["namkeen", "/images/products/namkeen-bowl.webp"],
  ["sourdough", "/images/products/sourdough-bread.webp"],
  ["loaf", "/images/products/sourdough-bread.webp"],
  ["egg", "/images/products/brown-eggs.webp"],
  ["spinach", "/images/products/baby-spinach.webp"],
  ["tomato", "/images/products/vine-tomatoes.webp"],
  ["oil", "/images/products/cold-oil-bottle.webp"],
  ["thandai", "/images/products/cold-oil-bottle.webp"],
  ["cooler", "/images/products/cold-oil-bottle.webp"],
  ["almond", "/images/products/almonds.webp"],
  ["cashew", "/images/products/cashews.webp"],
  ["cookie", "/images/products/cookies.webp"],
  ["strawberr", "/images/products/strawberries.webp"],
  ["milk", "/images/products/milk.webp"],
  ["pistachio", "/images/products/pistachios.webp"],
  ["mithai", "/images/products/sweets-box.webp"],
  ["katli", "/images/products/sweets-box.webp"],
  ["baklava", "/images/products/sweets-box.webp"],
  ["modak", "/images/products/sweets-box.webp"],
  ["soan papdi", "/images/products/sweets-box.webp"],
];

export function resolveFallbackImage(
  item: Pick<StoreProduct, "category" | "is_hot">
): string {
  const cat = item.category.toLowerCase();
  if (
    cat.includes("sweet") ||
    cat.includes("festival") ||
    cat.includes("decor") ||
    cat.includes("dry fruit")
  ) {
    return FALLBACK_SWEETS_IMAGE;
  }
  return FALLBACK_GROCERY_IMAGE;
}

export function resolveProductImage(
  item: Pick<StoreProduct, "product_id" | "name" | "category" | "is_hot" | "image_url">
): string {
  if (item.image_url && item.image_url.trim() !== "") {
    return item.image_url.trim();
  }
  const byId = EXPLICIT_SKU_IMAGES[item.product_id];
  if (byId) {
    return byId;
  }
  const lowerName = item.name.toLowerCase();
  for (const [needle, path] of KEYWORD_IMAGES) {
    if (lowerName.includes(needle)) {
      return path;
    }
  }
  return resolveFallbackImage(item);
}
