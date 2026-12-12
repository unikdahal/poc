package np.abhyas

import android.graphics.Color
import android.graphics.drawable.ColorDrawable
import android.view.Gravity
import android.view.View
import android.view.WindowManager
import android.widget.LinearLayout
import android.widget.ScrollView

/** Use one reachable bottom sheet for practice decisions, tagging, and preferences. */
internal fun MainActivity.sheet(title:String,content:LinearLayout.()->Unit) {
    val panel=LinearLayout(this).apply{
        orientation=LinearLayout.VERTICAL
        background=shape(colors.surface,0,24)
        pad(19,15)
    }
    panel.box(true){
        label(title,20,bold=true,weight=1f)
        actionIcon(this,17,"Close"){dialog?.dismiss()}
    }
    panel.content()
    val container=ScrollView(this).apply{
        addView(panel)
        clipToPadding=false
        pad(10,12)
    }
    val popup=popup().setView(container).create()
    dialog?.dismiss()
    dialog=popup
    popup.window?.apply {
        setGravity(Gravity.BOTTOM)
        setBackgroundDrawable(ColorDrawable(Color.TRANSPARENT))
        setSoftInputMode(WindowManager.LayoutParams.SOFT_INPUT_ADJUST_RESIZE)
    }
    popup.show()
    popup.window?.setLayout(minOf(resources.displayMetrics.widthPixels,dp(580)),WindowManager.LayoutParams.WRAP_CONTENT)
    popup.setOnDismissListener{if(dialog===popup)dialog=null}
}

internal fun MainActivity.ask(title:String,detail:String,yes:String,action:()->Unit) {
    sheet(title) {
        label(detail,16,colors.soft,gap=8)
        box(true,gap=10){
            button("Cancel",false,1f){dialog?.dismiss()}
            space()
            button(yes,true,1f){dialog?.dismiss();action()}
        }
    }
}

internal fun MainActivity.picker(title:String,options:List<String>,value:String?,onPick:(Int)->Unit){
    sheet(title) {
        options.forEachIndexed {i,item->
            val on=item==value
            box(true,if(on)colors.wash else colors.paper,pad=13,gap=6){
                minimumHeight=dp(48)
                label(item,15,if(on)colors.teal else colors.ink,true,weight=1f)
                if(on)icon(16,colors.teal,19)
                isSelected=on
                tap{dialog?.dismiss();onPick(i)}
            }
        }
    }
}
