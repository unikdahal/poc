package np.abhyas

import android.graphics.Color
import android.graphics.drawable.GradientDrawable
import android.view.Gravity
import android.view.View
import android.widget.*
import androidx.core.view.ViewCompat

internal val subjectIcons=listOf(12,24,25,26,27,28,29,30,31,32)

internal fun MainActivity.section(title:String,action:String="",go:(()->Unit)?=null) {
    body.box(true,gap=17) {
        label(title,18,bold=true,weight=1f).apply {
            minHeight=dp(if(go!=null)48 else 31);gravity=Gravity.CENTER_VERTICAL
            ViewCompat.setAccessibilityHeading(this,true)
        }
        if(go!=null)label(action,14,colors.teal,true).apply {
            minHeight=dp(48);minimumWidth=dp(48);gravity=Gravity.CENTER
            layoutParams.width=-2
            tap(go)
        }
    }
}

internal fun MainActivity.symbol(row:LinearLayout,index:Int,tint:Int=0,size:Int=42) {
    row.box {
        layoutParams.width=dp(size);layoutParams.height=dp(size)
        gravity=Gravity.CENTER
        background=shape(colors.pastel(tint),0,size/3)
        icon(index,colors.tint(tint),size/2)
    }
}

internal fun MainActivity.actionIcon(row:LinearLayout,index:Int,name:String,active:Boolean=false,action:()->Unit) {
    row.box {
        layoutParams.width=dp(48);layoutParams.height=dp(48)
        gravity=Gravity.CENTER
        icon(index,if(active)colors.teal else colors.ink,23)
        contentDescription=name
        if(active)background=shape(colors.wash,0,24)
        tap(action)
    }
}

internal fun MainActivity.link(title:String,subtitle:String,glyph:Int,tint:Int=0,tail:String="",click:()->Unit) {
    body.box(true,colors.surface,pad=13,gap=8){
        symbol(this,glyph,tint)
        space(12)
        box(weight=1f) {
            label(title,15,bold=true)
            if(subtitle.isNotBlank())label(subtitle,13,colors.soft,gap=3)
        }
        space(8)
        if(tail.isNotEmpty())label(tail,15,colors.tint(tint),true).layoutParams.width=-2
        else icon(10,colors.soft,16)
        tap(click)
    }
}

internal fun MainActivity.hero(mode:Int,tag:String,title:String,description:String,buttonLabel:String,action:()->Unit) {
    body.box(gap=12,pad=19) {
        background=Summit(mode,dp(24).toFloat())
        box(true) {
            box(weight=2.1f) {
                label(tag,11,0xffc6ddff.toInt(),true).letterSpacing=.105f
                label(title,23,Color.WHITE,true,gap=9)
                label(description,13,0xffe2ecff.toInt(),gap=7)
            }
            box(weight=1f)
        }
        label(buttonLabel,14,0xff202f70.toInt(),true,gap=18,center=true).apply {
            layoutParams.width=-2
            background=shape(Color.WHITE,0,15);minHeight=dp(48);pad(16,12)
            tap(action)
        }
    }
}

internal fun MainActivity.chaptersList(showAccuracy:Boolean=false) {
    val popular=study.weak().take(3)
    chapters.forEachIndexed {i,title->
        val pool=cards.filter {it.chapter==i+1}
        val (seen,retained,total)=study.progress(pool)
        val sections=topicKeys.filter {it.startsWith("${i+1}.")}
        val touched=sections.count{study.seen(study.topic(it))>0}
        val pct=100*seen/total
        body.box(true,colors.surface,pad=14,gap=9){
            symbol(this,subjectIcons[i],i+1,44)
            space(13)
            box(weight=1f){
                label(title,16,bold=true)
                label(if(showAccuracy)"${percent(pool)}   ·   $retained retained" else "Ch. ${i+1}     $touched / 6 sections started",13,colors.soft,gap=4)
                track(pct,colors.tint(i+1),colors.line,4,9)
            }
            space(10)
            icon(10,colors.soft,16)
            tap{open{
                heading("Chapter ${i+1} of 10",title)
                caption("$seen of $total methods tried    ·    $retained retained")
                body.meter(pct)
                body.button("Chapter mix   ·   12 questions"){practice(title,pool,12)}
                section("Sections")
                sections.forEach {t->
                    val list=study.topic(t)
                    val (tried,_,count)=study.progress(list)
                    val focus=t in popular && list.any{p.records[it.id]?.missed==true}
                    body.box(true,colors.surface,pad=14,gap=8) {
                        label(t,14,colors.tint(i+1),true,center=true).apply{
                            layoutParams.width=dp(49);minHeight=dp(43);background=shape(colors.pastel(i+1),0,12)
                        }
                        space(11)
                        box(weight=1f){
                            label(study.bank.topics.getValue(t).title,15,bold=true)
                            label(if(focus)"Needs review   ·   ${percent(list)}" else "$tried / $count methods tried",13,if(focus)colors.red else colors.soft,gap=3)
                        }
                        icon(10,colors.soft,17)
                        tap{open{detail(t)}}
                    }
                }
            }}
        }
    }
}

internal fun MainActivity.navigate(i:Int) {
    foot.box(true,pad=4) {
        listOf("Today","Topics","Review","Mocks","Progress").forEachIndexed { idx,title ->
            val active=i==idx
            val fg=if(active)colors.teal else colors.soft
            box(pad=3,weight=1f) {
                box {
                    layoutParams.width=dp(46);layoutParams.height=dp(30)
                    (layoutParams as LinearLayout.LayoutParams).gravity=Gravity.CENTER_HORIZONTAL
                    gravity=Gravity.CENTER
                    if(active)background=shape(colors.wash,0,16)
                    icon(idx,fg,21)
                }
                label(title,11,fg,active,gap=3,center=true)
                contentDescription=title
                isSelected=active
                tap { mainTab(idx) }
            }
        }
    }
}

internal fun MainActivity.choices(title:String,values:List<String>,selected:String,change:(String)->Unit) {
    section(title)
    val columns=if(resources.configuration.screenWidthDp<360 || p.large || resources.configuration.fontScale>1.1)2 else 3
    values.chunked(columns).forEach {group->
        body.box(true,gap=6){
            group.forEachIndexed {i,item->
                if(i>0)space(6)
                val on=item==selected
                label(item,14,if(on)colors.onPrimary else colors.ink,true,weight=1f,center=true).apply{
                    minHeight=dp(48);pad(3,10)
                    background=shape(if(on)colors.primary else colors.surface,0,13)
                    isSelected=on
                    tap{change(item);redraw()}
                }
            }
        }
    }
}

internal fun MainActivity.toggle(name:String,detail:String,value:Boolean,onChange:()->Unit) {
    body.box(true,colors.surface,pad=15,gap=8) {
        box(weight=1f) {
            label(name,16,bold=true)
            label(detail,14,colors.soft,gap=4)
        }
        space()
        box(true,pad=3) {
            layoutParams.width=dp(46)
            background=shape(if(value)colors.teal else colors.soft,0,18)
            gravity=if(value)Gravity.END else Gravity.START
            addView(View(context).apply {background=shape(colors.surface,0,12)},dp(21),dp(21))
        }
        contentDescription="$name, ${if(value)"on" else "off"}. $detail"
        tap{onChange();save();redraw()}
    }
}
