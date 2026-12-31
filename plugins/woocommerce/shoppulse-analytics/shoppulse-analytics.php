<?php
/**
 * Plugin Name: ShopPulse Analytics for WooCommerce
 * Description: Streams real-time WooCommerce product views, add-to-cart, checkout, and order line events to the ShopPulse Serverless Data Warehouse.
 * Version: 1.0.0
 * Author: Waleed Hassan & Hammad Khan (UET Lahore - DWBI)
 * Requires Plugins: woocommerce
 */

if ( ! defined( 'ABSPATH' ) ) {
    exit;
}

class ShopPulse_WooCommerce_Plugin {

    const OPT_ENDPOINT  = 'shoppulse_endpoint_url';
    const OPT_STORE_KEY = 'shoppulse_store_key';

    public static function init() {
        add_action( 'admin_menu', array( __CLASS__, 'register_menu' ) );
        add_action( 'template_redirect', array( __CLASS__, 'track_product_view' ) );
        add_action( 'woocommerce_add_to_cart', array( __CLASS__, 'track_add_to_cart' ), 10, 6 );
        add_action( 'woocommerce_before_checkout_form', array( __CLASS__, 'track_checkout_start' ) );
        add_action( 'woocommerce_thankyou', array( __CLASS__, 'track_purchase' ), 10, 1 );
    }

    public static function register_menu() {
        add_submenu_page(
            'woocommerce',
            'ShopPulse Analytics',
            'ShopPulse Analytics',
            'manage_woocommerce',
            'shoppulse-analytics',
            array( __CLASS__, 'render_settings_page' )
        );
    }

    public static function render_settings_page() {
        if ( ! current_user_can( 'manage_woocommerce' ) ) {
            return;
        }
        if ( isset( $_POST['shoppulse_save'] ) && check_admin_referer( 'shoppulse_settings_nonce' ) ) {
            update_option( self::OPT_ENDPOINT, esc_url_raw( wp_unslash( $_POST['endpoint_url'] ?? '' ) ) );
            update_option( self::OPT_STORE_KEY, sanitize_text_field( wp_unslash( $_POST['store_key'] ?? '' ) ) );
            echo '<div class="updated"><p>ShopPulse settings saved.</p></div>';
        }
        $endpoint  = get_option( self::OPT_ENDPOINT, 'http://localhost:8080/api/event' );
        $store_key = get_option( self::OPT_STORE_KEY, 'woo_demo_4b21e8' );
        ?>
        <div class="wrap">
            <h1>ShopPulse Analytics — Serverless DW Connector</h1>
            <form method="post">
                <?php wp_nonce_field( 'shoppulse_settings_nonce' ); ?>
                <table class="form-table">
                    <tr>
                        <th><label for="endpoint_url">Ingestion Endpoint URL</label></th>
                        <td><input type="url" id="endpoint_url" name="endpoint_url" class="regular-text" value="<?php echo esc_attr( $endpoint ); ?>" required /></td>
                    </tr>
                    <tr>
                        <th><label for="store_key">Store Key (Dim_Channel)</label></th>
                        <td><input type="text" id="store_key" name="store_key" class="regular-text" value="<?php echo esc_attr( $store_key ); ?>" required /></td>
                    </tr>
                </table>
                <?php submit_button( 'Save Settings', 'primary', 'shoppulse_save' ); ?>
            </form>
        </div>
        <?php
    }

    private static function send_events( $payload ) {
        $endpoint = get_option( self::OPT_ENDPOINT, 'http://localhost:8080/api/event' );
        if ( empty( $endpoint ) ) {
            return;
        }
        wp_remote_post( $endpoint, array(
            'timeout'  => 2,
            'blocking' => false,
            'headers'  => array( 'Content-Type' => 'application/json' ),
            'body'     => wp_json_encode( $payload ),
        ) );
    }

    private static function base_event( $event_type, $extra = array() ) {
        return array_merge( array(
            'event_id'    => 'woo-' . wp_generate_uuid4(),
            'event_type'  => $event_type,
            'store_key'   => get_option( self::OPT_STORE_KEY, 'woo_demo_4b21e8' ),
            'timestamp'   => gmdate( 'c' ),
            'customer_id' => is_user_logged_in() ? 'WOO-' . get_current_user_id() : 'GUEST',
            'source'      => 'woocommerce-plugin',
        ), $extra );
    }

    public static function track_product_view() {
        if ( ! function_exists( 'is_product' ) || ! is_product() ) {
            return;
        }
        $product = wc_get_product( get_the_ID() );
        if ( ! $product ) {
            return;
        }
        $terms = wp_get_post_terms( $product->get_id(), 'product_cat', array( 'fields' => 'names' ) );
        self::send_events( self::base_event( 'product_view', array(
            'product_id'   => $product->get_sku() ?: ( 'WOO-' . $product->get_id() ),
            'product_name' => $product->get_name(),
            'category'     => ! empty( $terms ) ? $terms[0] : 'General',
            'unit_price'   => (float) $product->get_price(),
            'quantity'     => 1,
        ) ) );
    }

    public static function track_add_to_cart( $cart_item_key, $product_id, $quantity ) {
        $product = wc_get_product( $product_id );
        if ( ! $product ) {
            return;
        }
        self::send_events( self::base_event( 'add_to_cart', array(
            'product_id'   => $product->get_sku() ?: ( 'WOO-' . $product->get_id() ),
            'product_name' => $product->get_name(),
            'unit_price'   => (float) $product->get_price(),
            'quantity'     => max( 1, (int) $quantity ),
        ) ) );
    }

    public static function track_checkout_start() {
        if ( ! WC()->cart || WC()->cart->is_empty() ) {
            return;
        }
        $items = WC()->cart->get_cart();
        $first = reset( $items );
        $product = $first['data'] ?? null;
        if ( ! $product ) {
            return;
        }
        self::send_events( self::base_event( 'checkout_start', array(
            'product_id'   => $product->get_sku() ?: ( 'WOO-' . $product->get_id() ),
            'product_name' => $product->get_name(),
            'unit_price'   => (float) $product->get_price(),
            'quantity'     => (int) ( $first['quantity'] ?? 1 ),
        ) ) );
    }

    public static function track_purchase( $order_id ) {
        if ( ! $order_id ) {
            return;
        }
        $order = wc_get_order( $order_id );
        if ( ! $order ) {
            return;
        }
        $batch = array();
        foreach ( $order->get_items() as $item_id => $item ) {
            $product = $item->get_product();
            $qty = max( 1, (int) $item->get_quantity() );
            $unit_price = $qty > 0 ? round( (float) $item->get_total() / $qty, 2 ) : 0;
            $batch[] = self::base_event( 'purchase', array(
                // Deterministic event_id ensures page reloads on Thank You page are de-duplicated by ETL
                'event_id'       => 'woo-' . $order->get_id() . '-' . $item_id,
                'order_id'       => 'WOO-' . $order->get_order_number(),
                'product_id'     => ( $product && $product->get_sku() ) ? $product->get_sku() : ( 'WOO-' . $item->get_product_id() ),
                'product_name'   => $item->get_name(),
                'unit_price'     => $unit_price,
                'quantity'       => $qty,
                'customer_id'    => $order->get_customer_id() ? 'WOO-' . $order->get_customer_id() : 'WOO-' . md5( strtolower( $order->get_billing_email() ) ),
                'customer_name'  => trim( $order->get_billing_first_name() . ' ' . $order->get_billing_last_name() ),
                'customer_email' => $order->get_billing_email(),
                'city'           => $order->get_billing_city() ?: 'Lahore',
            ) );
        }
        if ( ! empty( $batch ) ) {
            self::send_events( $batch );
        }
    }
}

add_action( 'plugins_loaded', array( 'ShopPulse_WooCommerce_Plugin', 'init' ) );
